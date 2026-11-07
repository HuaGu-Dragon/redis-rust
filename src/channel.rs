use std::collections::HashMap;

use anyhow::Context;
use tokio::{
    io::AsyncWriteExt,
    sync::{broadcast, mpsc, oneshot},
};
use tokio_stream::{StreamMap, wrappers::BroadcastStream};

use crate::{command::ParseCommand, resp::ser::to_string, server::ServerState};

const CHANNEL_CAPACITY: usize = 100;

pub type Subscriptions = StreamMap<String, BroadcastStream<String>>;

pub enum PubSub {
    Subscribe {
        name: String,
        reply: oneshot::Sender<broadcast::Receiver<String>>,
    },
    Publish {
        name: String,
        message: String,
        reply: oneshot::Sender<usize>,
    },
}

pub fn spawn() -> mpsc::Sender<PubSub> {
    let (tx, mut rx) = mpsc::channel(1024);

    tokio::spawn(async move {
        let mut channels: HashMap<String, broadcast::Sender<String>> = HashMap::new();

        while let Some(request) = rx.recv().await {
            match request {
                PubSub::Subscribe { name, reply } => {
                    let receiver = channels
                        .entry(name)
                        .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0)
                        .subscribe();
                    let _ = reply.send(receiver);
                }
                PubSub::Publish {
                    name,
                    message,
                    reply,
                } => {
                    let delivered = channels
                        .get(&name)
                        .map_or(0, |tx| tx.send(message).unwrap_or(0));
                    if delivered == 0 {
                        channels.remove(&name);
                    }
                    let _ = reply.send(delivered);
                }
            }
        }
    });

    tx
}

pub(crate) async fn subscribe(
    state: &ServerState,
    name: String,
    subscribed: &mut Subscriptions,
) -> anyhow::Result<()> {
    if subscribed.contains_key(&name) {
        return Ok(());
    }

    let (reply, rx) = oneshot::channel();
    state
        .pubsub
        .send(PubSub::Subscribe {
            name: name.clone(),
            reply,
        })
        .await
        .context("Send SUBSCRIBE request")?;

    let receiver = rx.await.context("Receive SUBSCRIBE receiver")?;
    subscribed.insert(name, BroadcastStream::new(receiver));

    Ok(())
}

pub(crate) async fn publish(
    state: &ServerState,
    name: String,
    message: String,
) -> anyhow::Result<usize> {
    let (reply, rx) = oneshot::channel();
    state
        .pubsub
        .send(PubSub::Publish {
            name,
            message,
            reply,
        })
        .await
        .context("Send PUBLISH request")?;

    rx.await.context("Receive PUBLISH result")
}

pub(crate) async fn handle_subscribed(
    com: ParseCommand,
    subscribed: &mut Subscriptions,
    writer: &mut tokio::net::tcp::WriteHalf<'_>,
) -> anyhow::Result<()> {
    match com {
        ParseCommand::Ping => {
            writer
                .write_all(
                    to_string(&["pong", ""])
                        .context("Serialize PONG")?
                        .as_bytes(),
                )
                .await?;
        }
        ParseCommand::UnSubscribe { name } => {
            subscribed.remove(&name);
            writer.write_all(to_string(&("unsubscribe", name, subscribed.len())).context("Serialize unsubscribe")?.as_bytes()).await?;
        }
        _ => writer.write_all(format!("-ERR Can't execute '{com}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n")
                    .as_bytes(),
                ).await.context("Send error response")?,
    }

    writer.flush().await.context("Flush response")?;
    Ok(())
}
