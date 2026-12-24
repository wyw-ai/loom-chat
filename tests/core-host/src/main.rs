//! A trusted Chat host consumes an event produced by the Python HTTP server.
use anyhow::{Result, ensure};
use loom_core::{
    bus::{EventBus, OutboxPublisher, RedisBus},
    db::Postgres,
    journal::Journal,
};
use std::env;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let bus = RedisBus::new(
        &env::var("LOOM_REDIS_URL")?,
        &env::var("LOOM_REDIS_STREAM")?,
    )?;
    let mut db = Postgres::new(&env::var("LOOM_DATABASE_URL")?, "chat")?.connect()?;
    // Chat has a dedicated database, unlike hosts which partition one database by schema.
    db.execute_batch("SET search_path TO public,pg_catalog")?;
    let journal = Journal::attach(&mut db, "chat")?;
    let group = "chat-verifier";
    let batch = bus.receive(group, "reader", "0-0").await?;
    ensure!(batch.entries.len() == 1);
    let entry = &batch.entries[0];
    let event = journal.get(&db, &entry.event_id)?;
    ensure!(event["event_id"] == entry.event_id && event["type"] == "message.created");
    ensure!(event["payload"]["message_id"] == env::var("EXPECTED_CHAT_MESSAGE")?);
    ensure!(event["payload"].get("content").is_none());
    ensure!(journal.unpublished(&db, 1)?.is_empty());
    bus.ack(group, &entry.receipt).await?;
    // Another host on the same stream may publish a reference Chat cannot resolve.
    bus.publish("foreign-ref").await?;
    Ok(())
}
