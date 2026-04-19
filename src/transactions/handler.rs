use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::mpsc::Sender};

use crate::{command::Command, resp::ser::to_string};

pub async fn handle_incr(
    k: &str,
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::Incr {
            k: k.to_string(),
            sender: tx,
        })
        .await
        .context("Send INCR request")?;

    let result = rx.await.context("Receive INCR result")?;

    if let Ok(n) = result {
        stream
            .write_all(to_string(&n).context("Serialize INCR result")?.as_bytes())
            .await
    } else {
        stream
            .write_all("-ERR value is not an integer or out of range\r\n".as_bytes())
            .await
    }
    .context("Send INCR result")
}
