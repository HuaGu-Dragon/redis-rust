use std::net::SocketAddr;

use anyhow::Context;
use tokio::io::AsyncWriteExt;

use crate::{command::ParseCommand, resp::ser::to_string};

pub struct Channel {
    pub subscribers: std::collections::HashSet<SocketAddr>,
}

pub(crate) async fn handle_subscribed(
    com: ParseCommand,
    _subscribed: &std::collections::HashSet<String>,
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
        _ => writer.write_all(format!("-ERR Can't execute '{com}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n")
                    .as_bytes(),
                ).await.context("Send error response")?,
    }

    writer.flush().await.context("Flush response")?;
    Ok(())
}
