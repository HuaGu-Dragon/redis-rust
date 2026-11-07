use std::{borrow::Cow, net::SocketAddr, sync::Arc};

use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::tcp::WriteHalf, sync::mpsc::Sender};

use crate::{
    CLI,
    command::{Command, ConfigArg, ParseCommand},
    resp::ser::to_string,
    server::ServerState,
};

pub const RESP_ID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

pub async fn process_request(
    command: ParseCommand,
    sender: &mut Sender<Command>,
    peer: SocketAddr,
    state: &Arc<ServerState>,
) -> anyhow::Result<Cow<'static, str>> {
    match command {
        ParseCommand::Ping => Ok(Cow::Borrowed("+PONG\r\n")),
        ParseCommand::ReplConf(_) => Ok(Cow::Borrowed("+OK\r\n")),
        ParseCommand::Echo { k } => Ok(k.into()),
        ParseCommand::Info { k } => handle_info(k).await,
        ParseCommand::Blpop { timeout, .. } => handle_blpop(command, peer, timeout, sender).await,
        ParseCommand::Xread { timeout, .. } => handle_xread(command, peer, timeout, sender).await,
        ParseCommand::Wait { num, timeout } => handle_wait(num, timeout, state).await,
        ParseCommand::Publish { name, message } => {
            let delivered = crate::channel::publish(state, name, message).await?;
            Ok(to_string(&delivered)
                .context("Serialize PUBLISH response")?
                .into())
        }
        ParseCommand::Config(ConfigArg::Get(k)) => match k {
            dir if dir.eq_ignore_ascii_case("dir") => Ok(Cow::Owned(to_string(&[
                "dir",
                &CLI.dir.display().to_string(),
            ])?)),
            dbfile if dbfile.eq_ignore_ascii_case("dbfilename") => Ok(Cow::Owned(to_string(&[
                "dbfilename",
                &CLI.dbfilename.display().to_string(),
            ])?)),
            _ => todo!(),
        },
        _ => {
            let (tx, rx) = tokio::sync::oneshot::channel();

            sender
                .send(Command::new(command, peer, tx))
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
    peer: SocketAddr,
    state: &Arc<ServerState>,
) -> anyhow::Result<()> {
    let result = process_request(command, sender, peer, state).await?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send result")?;
    stream.flush().await.context("Flush stream")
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
    peer: SocketAddr,
    timeout: f64,
    sender: &mut Sender<Command>,
) -> anyhow::Result<Cow<'static, str>> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(command, peer, tx))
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
    peer: SocketAddr,
    timeout: Option<u64>,
    sender: &mut Sender<Command>,
) -> anyhow::Result<Cow<'static, str>> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(command, peer, tx))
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

async fn handle_wait(
    num: usize,
    timeout: u64,
    state: &Arc<ServerState>,
) -> anyhow::Result<Cow<'static, str>> {
    let master_offset = state.repl_offset.load(std::sync::atomic::Ordering::Acquire);

    let count_valid_replicas = || {
        let acks = state.replica_acks.lock().unwrap();
        if master_offset == 0 {
            acks.len()
        } else {
            acks.values()
                .filter(|&&offset| offset >= master_offset)
                .count()
        }
    };

    let mut valid = count_valid_replicas();
    if master_offset == 0 || valid >= num {
        return Ok(to_string(&valid).context("Serialize WAIT response")?.into());
    }

    let com = to_string(&["REPLCONF", "GETACK", "*"]).context("Serialize REPLCONF GETACK")?;
    let n = com.len();

    state.write_tx.send(com).context("Send REPLCONF GETACK")?;

    state
        .repl_offset
        .fetch_add(n, std::sync::atomic::Ordering::Release);

    let duration = std::time::Duration::from_millis(timeout);
    let _ = tokio::time::timeout(duration, async {
        loop {
            state.wait_notify.notified().await;

            valid = count_valid_replicas();

            if valid >= num {
                break;
            }
        }
    })
    .await;

    valid = count_valid_replicas();

    Ok(to_string(&valid).context("Serialize WAIT response")?.into())
}
