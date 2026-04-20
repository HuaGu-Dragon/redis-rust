use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::mpsc::Sender};

use crate::command::{Command, ParseCommand, SetField};

pub async fn handle_ty(
    k: &str,
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::new(ParseCommand::Type { k: k.to_string() }, tx))
        .await
        .context("Send TYPE request")?;

    let result = rx.await.context("Receive TYPE result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send TYPE result")
}

pub async fn handle_get(
    k: &str,
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    sender
        .send(Command::new(ParseCommand::Get { k: k.to_string() }, tx))
        .await
        .context("Send GET request")?;

    let result = rx.await.context("Receive GET result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send Get result")
}

pub async fn handle_set(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let v = args.next().context("Parse value")?.to_string();

    let field = match args.next() {
        Some(s) => {
            let time = args.next().context("Parse time")?;

            match s {
                ex if ex.eq_ignore_ascii_case("EX") => {
                    Some(SetField::EX(time.parse().context("parse EX time")?))
                }
                px if px.eq_ignore_ascii_case("PX") => {
                    Some(SetField::PX(time.parse().context("parse PX time")?))
                }
                _ => todo!(),
            }
        }
        None => None,
    };

    let (tx, rx) = tokio::sync::oneshot::channel();
    sender
        .send(Command::new(ParseCommand::Set { k, v, field }, tx))
        .await
        .context("Send SET request")?;

    let result = rx.await.context("Receive SET result")?;

    stream
        .write_all(result.as_bytes())
        .await
        .context("Send SET result")
}
