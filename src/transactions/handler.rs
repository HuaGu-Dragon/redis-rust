use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::mpsc::Sender};

use crate::command::{Command, ParseCommand};

pub async fn handle_incr(
    k: &str,
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::Incr { k: k.to_string() }, tx))
        .await
        .context("Send INCR request")?;

    let result = rx.await.context("Receive INCR result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send INCR result")
}
