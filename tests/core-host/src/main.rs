//! Loopback-only Chat acceptance host. Each connection authenticates once.
//! No external consumer, Redis, or plugin is required.
use anyhow::{Context, Result, bail, ensure};
use loom_core::{
    db::{Connection, OptionalExtension, TransactionBehavior, params},
    journal::Journal,
};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};
use uuid::Uuid;

fn key<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .filter(|s| !s.is_empty())
        .context("required string")
}
fn allowed(db: &Connection, scope: &str, actor: &str) -> Result<()> {
    ensure!(
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM members WHERE scope=? AND actor=?)",
            [scope, actor],
            |r| r.get::<_, bool>(0)
        )?,
        "forbidden"
    );
    Ok(())
}
struct Sub {
    actor: String,
    scope: Option<String>,
    client: Uuid,
    queue: mpsc::SyncSender<Value>,
}
struct Chat {
    db: Connection,
    events: Journal,
    subs: Vec<Sub>,
    actors: Vec<String>,
}

impl Chat {
    fn send(&mut self, actor: &str, p: &Value) -> Result<Value> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let scope = if let Some(peer) = p["actor_id"].as_str() {
            ensure!(
                self.actors.iter().any(|s| s == peer) && p["scope_id"].is_null() && peer != actor,
                "invalid target"
            );
            let mut pair = [peer, actor];
            pair.sort();
            let uid = json!(pair).to_string();
            tx.execute(
                "INSERT INTO pairs VALUES(?,?) ON CONFLICT DO NOTHING",
                params![uid, Uuid::new_v4().to_string()],
            )?;
            let s: String =
                tx.query_row("SELECT scope FROM pairs WHERE pair=?", [uid], |r| r.get(0))?;
            for a in pair {
                tx.execute(
                    "INSERT INTO members VALUES(?,?) ON CONFLICT DO NOTHING",
                    [s.as_str(), a],
                )?;
            }
            s
        } else {
            key(p, "scope_id")?.to_string()
        };
        allowed(&tx, &scope, actor)?;
        let content = key(p, "content")?;
        let reply = p["reply_to_message_id"].as_str();
        let retry = p["idempotency_key"].as_str();
        if let Some(k) = retry
            && let Some(doc) = tx
                .query_row(
                    "SELECT body FROM messages WHERE scope=? AND author=? AND token=?",
                    [&scope, actor, k],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
        {
            let v: Value = serde_json::from_str(&doc)?;
            ensure!(
                v["content"] == content && v["reply_to_message_id"].as_str() == reply,
                "conflicting retry"
            );
            return Ok(v);
        }
        if let Some(mid) = reply {
            tx.query_row(
                "SELECT 1 FROM messages WHERE scope=? AND mid=?",
                [scope.as_str(), mid],
                |_| Ok(()),
            )?;
        }
        let pos: i64 = tx.query_row(
            "SELECT COALESCE(MAX(pos),0)+1 FROM messages WHERE scope=?",
            [&scope],
            |r| r.get(0),
        )?;
        let now = chrono::Utc::now().to_rfc3339();
        let mid = Uuid::new_v4().to_string();
        let eid = Uuid::new_v4().to_string();
        let pointer = json!({"scope_id":scope,"message_id":mid,"position":pos});
        let mut msg = pointer.clone();
        msg["created_at"] = json!(now);
        msg["author_actor_id"] = json!(actor);
        msg["content"] = json!(content);
        if let Some(id) = reply {
            msg["reply_to_message_id"] = json!(id);
        }
        tx.execute(
            "INSERT INTO messages VALUES(?,?,?,?,?,?)",
            params![scope, mid, pos, actor, retry, msg.to_string()],
        )?;
        self.events.append(&tx,&eid,&json!({"event_id":eid,"type":"message.created","schema_version":1,"occurred_at":now,"payload":pointer}))?;
        tx.commit()?;
        Ok(msg)
    }
    fn call(
        &mut self,
        client: Uuid,
        actor: &str,
        queue: &mpsc::SyncSender<Value>,
        req: &Value,
    ) -> Result<Value> {
        let p = &req["params"];
        let scope = p["scope_id"].as_str();
        match key(req, "method")? {
            "send" => self.send(actor, p),
            "subscribe" => {
                if let Some(s) = scope {
                    allowed(&self.db, s, actor)?
                }
                self.subs.retain(|s| s.client != client);
                self.subs.push(Sub {
                    actor: actor.to_string(),
                    scope: scope.map(String::from),
                    client,
                    queue: queue.clone(),
                });
                Ok(json!(true))
            }
            "scopes" => {
                let q = self
                    .db
                    .prepare("SELECT scope FROM members WHERE actor=? ORDER BY scope")?;
                let items = q
                    .query_map([actor], |r| r.get::<_, String>(0))?
                    .collect::<loom_core::db::Result<Vec<_>>>()?;
                Ok(json!(items))
            }
            "history" | "get" => {
                let s = scope.context("scope required")?;
                allowed(&self.db, s, actor)?;
                if req["method"] == "get" {
                    let raw: String = self.db.query_row(
                        "SELECT body FROM messages WHERE scope=? AND mid=?",
                        [s, key(p, "message_id")?],
                        |r| r.get(0),
                    )?;
                    return Ok(serde_json::from_str(&raw)?);
                }
                let n = p["limit"].as_i64().unwrap_or(100);
                let after = p["after_position"].as_i64().unwrap_or(0);
                ensure!(after >= 0 && (1..=100).contains(&n), "invalid pagination");
                let q = self.db.prepare(
                    "SELECT body FROM messages WHERE scope=? AND pos>? ORDER BY pos LIMIT ?",
                )?;
                let mut out = Vec::new();
                for row in q.query_map(params![s, after, n + 1], |r| r.get::<_, String>(0))? {
                    out.push(serde_json::from_str::<Value>(&row?)?)
                }
                let more = out.len() > n as usize;
                out.truncate(n as usize);
                Ok(json!({"messages":out,"has_more":more}))
            }
            "remove" => {
                let s = scope.context("missing group")?;
                let member = key(p, "actor_id")?;
                self.db.query_row(
                    "SELECT 1 FROM groups_ WHERE scope=? AND owner=?",
                    [s, actor],
                    |_| Ok(()),
                )?;
                self.db
                    .execute("DELETE FROM members WHERE scope=? AND actor=?", [s, member])?;
                Ok(json!(true))
            }
            _ => bail!("unknown method"),
        }
    }
    fn push(&mut self) -> Result<()> {
        for eid in self.events.unpublished(&self.db, 32)? {
            let event = self.events.get(&self.db, &eid)?;
            let p = &event["payload"];
            let scope = key(p, "scope_id")?;
            for sub in &self.subs {
                if sub.scope.as_deref().is_none_or(|s| s == scope)
                    && allowed(&self.db, scope, &sub.actor).is_ok()
                {
                    // A slow subscriber can always catch up through history.
                    let _ = sub.queue.try_send(
                        json!({"jsonrpc":"2.0","method":"chat.message.available","params":p}),
                    );
                }
            }
            self.events.published(&self.db, &eid)?;
        }
        Ok(())
    }
}
type Shared = Arc<Mutex<Chat>>;
fn client(mut sock: TcpStream, state: Shared, auth: Arc<Value>, id: Uuid) -> Result<()> {
    let mut reader = BufReader::new(sock.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let login: Value = serde_json::from_str(&line)?;
    ensure!(login["method"] == "connect", "authentication required");
    let actor = key(&auth, key(&login["params"], "token")?)?.to_string();
    writeln!(
        sock,
        "{}",
        json!({"jsonrpc":"2.0","id":login["id"],"result":{"actor_id":actor}})
    )?;
    let (queue, rx) = mpsc::sync_channel::<Value>(128);
    let writer = state.clone();
    let wactor = actor.clone();
    thread::spawn(move || {
        let _ = sock.set_write_timeout(Some(Duration::from_secs(2)));
        for msg in rx {
            if msg["method"] == "chat.message.available" {
                let c = writer.lock().unwrap();
                if allowed(&c.db, msg["params"]["scope_id"].as_str().unwrap(), &wactor).is_err() {
                    continue;
                }
            }
            if writeln!(sock, "{msg}").is_err() {
                break;
            }
        }
    });
    for l in reader.lines() {
        let req: Value = serde_json::from_str(&l?)?;
        let result = state.lock().unwrap().call(id, &actor, &queue, &req);
        let mut out = json!({"jsonrpc":"2.0","id":req["id"]});
        match result {
            Ok(v) => out["result"] = v,
            Err(_) => out["error"] = json!({"code":-32000,"message":"request rejected"}),
        }
        queue.send(out)?;
    }
    Ok(())
}
fn main() -> Result<()> {
    let path = std::env::args().nth(1).context("database")?;
    let auth: Value = serde_json::from_str(&std::env::var("CHAT_TEST_ACTORS")?)?;
    let actors = auth
        .as_object()
        .context("tokens")?
        .values()
        .filter_map(|v| v.as_str().map(String::from))
        .collect();
    let (events, db) = Journal::open(path, "chat")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS pairs(pair TEXT PRIMARY KEY,scope TEXT UNIQUE);
        CREATE TABLE IF NOT EXISTS members(scope TEXT,actor TEXT,PRIMARY KEY(scope,actor));
        CREATE TABLE IF NOT EXISTS groups_(scope TEXT PRIMARY KEY,owner TEXT);
        CREATE TABLE IF NOT EXISTS messages(scope TEXT,mid TEXT UNIQUE,pos INTEGER,author TEXT,token TEXT,body TEXT,PRIMARY KEY(scope,pos),UNIQUE(scope,author,token));")?;
    let state = Arc::new(Mutex::new(Chat {
        db,
        events,
        actors,
        subs: Vec::new(),
    }));
    let auth = Arc::new(auth);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    println!("{}", listener.local_addr()?);
    let dispatcher = state.clone();
    // Test barrier outside the transaction, at the point where a transport
    // could be temporarily unavailable. Never interferes with committed reads.
    let hold = std::env::var_os("CHAT_TEST_PAUSE").map(std::path::PathBuf::from);
    thread::spawn(move || {
        loop {
            if !hold.as_ref().is_some_and(|p| p.exists())
                && let Err(e) = dispatcher.lock().unwrap().push()
            {
                eprintln!("{e}")
            }
            thread::sleep(Duration::from_millis(20));
        }
    });
    for stream in listener.incoming() {
        let s = stream?;
        let c = state.clone();
        let auth = auth.clone();
        let id = Uuid::new_v4();
        thread::spawn(move || {
            let _ = client(s, c.clone(), auth, id);
            c.lock().unwrap().subs.retain(|s| s.client != id);
        });
    }
    Ok(())
}
