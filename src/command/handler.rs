use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::tcp::WriteHalf, sync::mpsc::Sender};

use crate::{
    CLI, EMPTY_RDB,
    command::{Command, ParseCommand},
    resp::ser::to_string,
};

const RESP_ID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

pub async fn handle_request(
    command: ParseCommand,
    sender: &mut Sender<Command>,
    stream: &mut WriteHalf<'_>,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    match command {
        ParseCommand::Ping => stream.write_all(b"+PONG\r\n").await.context("Send PONG"),
        ParseCommand::ReplConf(_) => stream.write_all(b"+OK\r\n").await.context("Send OK"),
        ParseCommand::Echo { k } => stream.write_all(k.as_bytes()).await.context("Send ECHO"),
        ParseCommand::Psync { id, offset } => handle_psync(id, offset, stream).await,
        ParseCommand::Info { k } => handle_info(k, stream).await,
        ParseCommand::Blpop { timeout, .. } => handle_blpop(command, timeout, sender, stream).await,
        ParseCommand::Xread { timeout, .. } => handle_xread(command, timeout, sender, stream).await,
        _ => {
            sender
                .send(Command::new(command, tx))
                .await
                .context("Send request")?;

            let result = rx.await.context("Receive INCR result")?;

            stream
                .write_all(result.as_bytes())
                .await
                .context("Send result")
        }
    }
}

async fn handle_info(k: String, stream: &mut WriteHalf<'_>) -> anyhow::Result<()> {
    if k.eq_ignore_ascii_case("replication") {
        let role = if CLI.replicaof.is_none() {
            "master"
        } else {
            "slave"
        };

        let info = to_string(&format_args!(
            "role:{role}\r\nmaster_replid:{RESP_ID}\r\nmaster_repl_offset:0"
        ))
        .context("Serialize replication info")?;

        stream
            .write_all(info.as_bytes())
            .await
            .context("Send replication info")?;
    }

    Ok(())
}

async fn handle_blpop(
    command: ParseCommand,
    timeout: f64,
    sender: &mut Sender<Command>,
    stream: &mut WriteHalf<'_>,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(command, tx))
        .await
        .context("Send BLPOP request")?;

    let result = if timeout == 0.0 {
        Some(rx.await.context("Receive BLPOP result")?)
    } else {
        let duration = std::time::Duration::from_secs_f64(timeout);
        match tokio::time::timeout(duration, rx).await {
            Ok(v) => Some(v.context("Receive BLPOP result")?),
            Err(_) => None,
        }
    };

    let response = match result {
        Some(res) => res,
        None => "*-1\r\n".into(),
    };

    stream
        .write_all(response.as_bytes())
        .await
        .context("Send BLPOP result")
}

async fn handle_xread(
    command: ParseCommand,
    timeout: Option<u64>,
    sender: &mut Sender<Command>,
    stream: &mut WriteHalf<'_>,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(command, tx))
        .await
        .context("Send XREAD request")?;

    let result = if let Some(n) = timeout
        && n != 0
    {
        let duration = std::time::Duration::from_millis(n);
        match tokio::time::timeout(duration, rx).await {
            Ok(v) => Some(v.context("Receive XREAD result")?),
            Err(_) => None,
        }
    } else {
        Some(rx.await.context("Receive XREAD result")?)
    };

    let response = match result {
        Some(res) => res,
        None => "*-1\r\n".into(),
    };

    stream
        .write_all(response.as_bytes())
        .await
        .context("Send XREAD result")
}

async fn handle_psync(
    _id: String,
    _offset: String,
    stream: &mut WriteHalf<'_>,
) -> anyhow::Result<()> {
    stream
        .write_all(format!("+FULLRESYNC {RESP_ID} 0\r\n").as_bytes())
        .await
        .context("Send PSYNC response")?;

    stream
        .write_all(format!("${}\r\n", EMPTY_RDB.len()).as_bytes())
        .await
        .context("Write header")?;

    stream.write_all(EMPTY_RDB).await.context("Write RDB")
}
