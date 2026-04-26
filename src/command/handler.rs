use std::borrow::Cow;

use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::tcp::WriteHalf, sync::mpsc::Sender};

use crate::{
    CLI,
    command::{Command, ParseCommand},
    resp::ser::to_string,
};

pub const RESP_ID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

pub async fn process_request(
    command: ParseCommand,
    sender: &mut Sender<Command>,
) -> anyhow::Result<Cow<'static, str>> {
    match command {
        ParseCommand::Ping => Ok(Cow::Borrowed("+PONG\r\n")),
        ParseCommand::ReplConf(_) => Ok(Cow::Borrowed("+OK\r\n")),
        ParseCommand::Echo { k } => Ok(k.into()),
        ParseCommand::Info { k } => handle_info(k).await,
        ParseCommand::Blpop { timeout, .. } => handle_blpop(command, timeout, sender).await,
        ParseCommand::Xread { timeout, .. } => handle_xread(command, timeout, sender).await,
        _ => {
            let (tx, rx) = tokio::sync::oneshot::channel();

            sender
                .send(Command::new(command, tx))
                .await
                .context("Send request")?;

            rx.await.context("Receive result")
        }
    }
}

pub async fn handle_request(
    command: ParseCommand,
    sender: &mut Sender<Command>,
    stream: &mut WriteHalf<'_>,
) -> anyhow::Result<()> {
    let result = process_request(command, sender).await?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send result")
}

async fn handle_info(k: String) -> anyhow::Result<Cow<'static, str>> {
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

        return Ok(info.into());
    }

    anyhow::bail!("-Err\r\n")
}

async fn handle_blpop(
    command: ParseCommand,
    timeout: f64,
    sender: &mut Sender<Command>,
) -> anyhow::Result<Cow<'static, str>> {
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

    Ok(response)
}

async fn handle_xread(
    command: ParseCommand,
    timeout: Option<u64>,
    sender: &mut Sender<Command>,
) -> anyhow::Result<Cow<'static, str>> {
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

    Ok(response)
}
