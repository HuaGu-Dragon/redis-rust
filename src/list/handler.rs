use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::mpsc::Sender};

use crate::command::{Command, ParseCommand};

pub async fn handle_lpop(
    k: &str,
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::LPop { k: k.to_string() }, tx))
        .await
        .context("Send LPOP request")?;

    let result = rx.await.context("Receive LPOP result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send LPOP result")
}

pub async fn handle_len(
    k: &str,
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::LLen { k: k.to_string() }, tx))
        .await
        .context("Send LLEN request")?;

    let result = rx.await.context("Receive LLEN result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send LLEN result")
}

pub async fn handle_lpush(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();

    // TODO: Ty should require be a string, not check here
    let v = args.map(|s| s.to_string()).collect();

    let (tx, rx) = tokio::sync::oneshot::channel();
    sender
        .send(Command::new(ParseCommand::LPush { k, v }, tx))
        .await
        .context("Send LPUSH request")?;

    let result = rx.await.context("Receive LPUSH result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send LPUSH result")
}

pub async fn handle_rpush(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();

    // TODO: Ty should require be a string, not check here
    let v = args.map(|s| s.to_string()).collect();

    let (tx, rx) = tokio::sync::oneshot::channel();
    sender
        .send(Command::new(ParseCommand::RPush { k, v }, tx))
        .await
        .context("Send RPUSH request")?;

    let result = rx.await.context("Receive RPUSH result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send RPUSH result")
}

pub async fn handle_lrange(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let start = args.next().context("Parse value")?.to_string();
    let start = start.parse::<isize>().context("Parse start")?;

    let end = args.next().context("Parse value")?.to_string();
    let end = end.parse::<isize>().context("Parse start")?;

    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::LRange { k, start, end }, tx))
        .await
        .context("Send LRANGE request")?;

    let result = rx.await.context("Receive LRANGE result")?;

    stream
        .write_all(&result.as_bytes())
        .await
        .context("Send LRANGE result")
}

pub async fn handle_lpop_multi(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let n = args.next().context("Parse value")?.to_string();
    let n = n.parse::<usize>().context("Parse n")?;

    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::LPopMultiple { k, n }, tx))
        .await
        .context("Send LPOP request")?;

    let result = rx.await.context("Receive LPOP result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send LPOP result")
}

pub async fn handle_blpop(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let n = args.next().context("Parse value")?.to_string();
    let n = n.parse::<f64>().context("Parse n")?;

    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::Blpop { k }, tx))
        .await
        .context("Send BLPOP request")?;

    let result = if n == 0.0 {
        Some(rx.await.context("Receive BLPOP result")?)
    } else {
        let duration = std::time::Duration::from_secs_f64(n);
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
