PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS scopes (
 id TEXT PRIMARY KEY, title TEXT NOT NULL, pair TEXT UNIQUE,
 last_position INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS members (
 scope TEXT NOT NULL REFERENCES scopes(id), actor TEXT NOT NULL,
 rights TEXT NOT NULL, active INTEGER NOT NULL, revision INTEGER NOT NULL,
 PRIMARY KEY(scope,actor)
);
CREATE INDEX IF NOT EXISTS actor_scopes ON members(actor,active,scope);
CREATE TABLE IF NOT EXISTS messages (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL REFERENCES scopes(id),
 position INTEGER NOT NULL CHECK(position BETWEEN 1 AND 9007199254740991),
 author TEXT NOT NULL, caller TEXT NOT NULL, delegation TEXT,
 doc TEXT NOT NULL, UNIQUE(scope,position)
);
CREATE TABLE IF NOT EXISTS sends (
 caller TEXT NOT NULL, destination TEXT NOT NULL, key TEXT NOT NULL,
 fingerprint TEXT NOT NULL, message_id TEXT NOT NULL REFERENCES messages(id),
 PRIMARY KEY(caller,destination,key)
);
CREATE TABLE IF NOT EXISTS events (
 seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
 scope TEXT NOT NULL, message_id TEXT NOT NULL UNIQUE REFERENCES messages(id),
 event TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS scope_events ON events(scope,seq);
CREATE TABLE IF NOT EXISTS chat_runtime (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 mode TEXT NOT NULL CHECK(mode IN ('sqlite','core')),
 ready INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS subscriptions (
 actor TEXT NOT NULL, scope TEXT NOT NULL, name TEXT NOT NULL,
 generation TEXT NOT NULL, cursor INTEGER NOT NULL, inflight TEXT, last_ack TEXT,
 PRIMARY KEY(actor,scope,name)
);
CREATE TABLE IF NOT EXISTS membership_receipts (
 caller TEXT NOT NULL, action TEXT NOT NULL, key TEXT NOT NULL,
 fingerprint TEXT NOT NULL, result TEXT NOT NULL,
 PRIMARY KEY(caller,action,key)
);
CREATE TABLE IF NOT EXISTS delegations (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL REFERENCES scopes(id), author TEXT NOT NULL,
 caller TEXT NOT NULL, revision INTEGER NOT NULL, active INTEGER NOT NULL,
 UNIQUE(scope,author,caller)
);
