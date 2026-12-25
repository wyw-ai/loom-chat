CREATE TABLE IF NOT EXISTS scopes (
 id TEXT PRIMARY KEY, title TEXT NOT NULL, pair TEXT UNIQUE,
 last_position BIGINT NOT NULL DEFAULT 0
);
-- Commit the bounded preview with the cursor. Sidebar reads never load message bodies.
ALTER TABLE scopes ADD COLUMN IF NOT EXISTS last_message TEXT;
CREATE TABLE IF NOT EXISTS members (
 scope TEXT NOT NULL REFERENCES scopes(id), actor TEXT NOT NULL,
 rights TEXT NOT NULL, active INTEGER NOT NULL, revision BIGINT NOT NULL,
 PRIMARY KEY(scope,actor)
);
-- Caller-specific lower bound for new-message notifications, independent of history visibility.
ALTER TABLE members ADD COLUMN IF NOT EXISTS notify_after BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS actor_scopes ON members(actor,active,scope);
CREATE TABLE IF NOT EXISTS messages (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL REFERENCES scopes(id),
 position BIGINT NOT NULL CHECK(position BETWEEN 1 AND 9007199254740991),
 author TEXT NOT NULL, caller TEXT NOT NULL, delegation TEXT,
 doc TEXT NOT NULL, UNIQUE(scope,position)
);
CREATE TABLE IF NOT EXISTS sends (
 caller TEXT NOT NULL, destination TEXT NOT NULL, key TEXT NOT NULL,
 fingerprint TEXT NOT NULL, message_id TEXT NOT NULL REFERENCES messages(id),
 PRIMARY KEY(caller,destination,key)
);
CREATE TABLE IF NOT EXISTS events (
 seq BIGINT PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
 scope TEXT NOT NULL, message_id TEXT NOT NULL UNIQUE REFERENCES messages(id),
 event TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS scope_events ON events(scope,seq);
CREATE TABLE IF NOT EXISTS chat_runtime (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 ready BIGINT NOT NULL CHECK(ready>=0)
);
CREATE TABLE IF NOT EXISTS subscriptions (
 actor TEXT NOT NULL, scope TEXT NOT NULL, name TEXT NOT NULL,
 generation TEXT NOT NULL, cursor BIGINT NOT NULL, inflight TEXT, last_ack TEXT,
 PRIMARY KEY(actor,scope,name)
);
CREATE TABLE IF NOT EXISTS membership_receipts (
 caller TEXT NOT NULL, action TEXT NOT NULL, key TEXT NOT NULL,
 fingerprint TEXT NOT NULL, result TEXT NOT NULL,
 PRIMARY KEY(caller,action,key)
);
CREATE TABLE IF NOT EXISTS delegations (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL REFERENCES scopes(id), author TEXT NOT NULL,
 caller TEXT NOT NULL, revision BIGINT NOT NULL, active INTEGER NOT NULL,
 UNIQUE(scope,author,caller)
);

-- This one-row watermark is allocated at the end of a message transaction.
-- A sequence alone could become visible out of commit order and skip a send.
INSERT INTO chat_runtime VALUES (1,0) ON CONFLICT DO NOTHING;

-- Loom Core Journal v1. Namespaces in this database belong to Chat only.
CREATE TABLE IF NOT EXISTS core_version(ns TEXT PRIMARY KEY, v INTEGER NOT NULL);
INSERT INTO core_version VALUES('chat',1) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS core_events (
 seq BIGSERIAL PRIMARY KEY, ns TEXT NOT NULL, id TEXT NOT NULL,
 body TEXT NOT NULL, published INTEGER NOT NULL DEFAULT 0, UNIQUE(ns,id)
);
CREATE INDEX IF NOT EXISTS core_unpublished ON core_events(ns,published,seq);

CREATE TABLE IF NOT EXISTS coverage (
 view TEXT NOT NULL, scope TEXT NOT NULL, position BIGINT NOT NULL,
 checked_at_ms BIGINT NOT NULL, gap TEXT, PRIMARY KEY(view,scope)
);
CREATE TABLE IF NOT EXISTS operators (view TEXT PRIMARY KEY, identity TEXT NOT NULL);
