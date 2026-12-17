//! In-process Chat storage. One connection per HTTP thread. Never mix
//! Python's SQLite implementation with Rust's SQLite handle or lock table.
use anyhow::{Context, Result, bail, ensure};
use loom_core::{db, journal::Journal};
use rusqlite::{Connection, TransactionBehavior, params_from_iter};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    ffi::{CStr, CString, c_char},
    time::Duration,
};

const NAMESPACE: &str = "chat";
thread_local! {
    static DB: RefCell<Option<Connection>> = const { RefCell::new(None) };
}

// This wrapper never leaves the call. The parent owns the handle, has no
// statement executing and stays exclusively borrowed until the wrapper drops.
fn core<T>(db: &mut Connection, call: impl FnOnce(&mut db::Connection) -> Result<T>) -> Result<T> {
    // SAFETY: both wrappers use the same linked rusqlite, on this thread.
    // from_handle borrows the pointer without closing it on drop.
    let borrowed = unsafe { Connection::from_handle(db.handle())? };
    call(&mut db::Connection::sqlite(borrowed))
}

fn request(slot: &mut Option<Connection>, request: Value) -> Result<Value> {
    let op = request["op"].as_str().context("missing operation")?;
    if op == "open" {
        ensure!(slot.is_none(), "connection already open");
        let db = Connection::open(request["path"].as_str().context("path")?)?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.execute_batch("PRAGMA foreign_keys=ON")?;
        *slot = Some(db);
        return Ok(Value::Null);
    }
    if op == "close" {
        slot.take();
        return Ok(Value::Null);
    }
    let db = slot.as_mut().context("closed connection")?;
    match op {
        "init" => core(db, |c| {
            Journal::attach(c, NAMESPACE)?;
            Ok(Value::Null)
        }),
        "append" => {
            ensure!(!db.is_autocommit(), "no Chat write transaction");
            let event = &request["event"];
            let eid = event["event_id"].as_str().context("missing event ID")?;
            core(db, |c| {
                Journal::handle(NAMESPACE).append(c, eid, event)?;
                Ok(Value::Null)
            })
        }
        "dispatch" => core(db, |c| {
            let journal = Journal::handle(NAMESPACE);
            if journal.unpublished(c, 1)?.is_empty() {
                return Ok(json!(0));
            }
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let events = journal.unpublished(&tx, 64)?;
            for id in &events {
                let event = journal.get(&tx, id)?;
                let (seq, body): (i64, String) =
                    tx.query_row("SELECT seq,event FROM events WHERE event_id=?", [id], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?;
                ensure!(
                    event == serde_json::from_str::<Value>(&body)?,
                    "event mismatch"
                );
                ensure!(tx.execute(
                    "UPDATE chat_runtime SET ready=? WHERE singleton=1 AND mode='core' AND ready=?",
                    [seq, seq - 1],
                )? == 1, "missing event");
                journal.published(&tx, id)?;
            }
            tx.commit()?;
            Ok(json!(events.len()))
        }),
        "script" => {
            db.execute_batch(request["sql"].as_str().context("missing schema")?)?;
            Ok(Value::Null)
        }
        "query" => {
            use rusqlite::types::Value as Cell;
            let mut stmt = db.prepare(request["sql"].as_str().context("missing SQL")?)?;
            let names = stmt
                .column_names()
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>();
            let args = request["args"]
                .as_array()
                .context("missing arguments")?
                .iter()
                .map(|v| {
                    Ok(match v {
                        Value::String(s) => Cell::Text(s.clone()),
                        Value::Null => Cell::Null,
                        Value::Number(n) => Cell::Integer(n.as_i64().context("invalid integer")?),
                        _ => bail!("invalid parameter"),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let mut result = Vec::new();
            let mut rows = stmt.query(params_from_iter(args))?;
            while let Some(row) = rows.next()? {
                let mut cells = Vec::new();
                for i in 0..names.len() {
                    cells.push(match row.get::<_, rusqlite::types::Value>(i)? {
                        rusqlite::types::Value::Null => Value::Null,
                        rusqlite::types::Value::Text(s) => Value::String(s),
                        rusqlite::types::Value::Integer(n) => json!(n),
                        _ => bail!("unexpected Chat column"),
                    });
                }
                result.push(cells);
            }
            Ok(json!([names, result]))
        }
        _ => bail!("invalid operation"),
    }
}

/// # Safety
/// Caller supplies a NUL-terminated UTF-8 JSON request. Free the one returned
/// string with chat_release. A null response signals an unsuccessful operation.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn chat_store(data: *const c_char) -> *mut c_char {
    std::panic::catch_unwind(|| -> Result<_> {
        ensure!(!data.is_null(), "missing request");
        let input = serde_json::from_slice(unsafe { CStr::from_ptr(data) }.to_bytes())?;
        let reply = DB.with(|db| request(&mut db.borrow_mut(), input))?;
        Ok(CString::new(reply.to_string())?.into_raw())
    })
    .ok()
    .and_then(Result::ok)
    .unwrap_or(std::ptr::null_mut())
}

/// # Safety
/// Only a live pointer from chat_store may be released, exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn chat_release(data: *mut c_char) {
    if !data.is_null() {
        drop(unsafe { CString::from_raw(data) });
    }
}
