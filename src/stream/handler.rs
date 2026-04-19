use anyhow::Context;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::mpsc::Sender};

use crate::{
    command::Command,
    resp::ser::to_string,
    stream::{parse_id, parse_start_end_id, parse_xread_id},
};

pub async fn handle_xadd(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let id = args.next().context("Parse id")?.to_string();

    let mut fields = Vec::with_capacity(args.size_hint().0);
    let (ms, seq) = parse_id(&id).context("Parse id into (ms, seq)")?;

    while let Some(key) = args.next() {
        let value = args.next().context("Parse value")?.to_string();
        fields.push((key.to_string(), value));
    }

    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::Xadd {
            k,
            ms,
            seq,
            fields,
            sender: tx,
        })
        .await
        .context("Send XADD request")?;

    let result = rx.await.context("Receive XADD result")?;

    match result {
        Ok(s) => {
            stream
                .write_all(to_string(&s).context("Serialize XADD result")?.as_bytes())
                .await
        }
        Err(e) => stream.write_all(format!("-{e}\r\n").as_bytes()).await,
    }
    .context("Send XADD result")
}

pub async fn handle_xrange(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();

    let start = args.next().context("Parse start")?.to_string();
    let end = args.next().context("Parse end")?.to_string();

    let (start_ms, start_seq) = parse_start_end_id(&start, true).context("Parse start id")?;
    let (end_ms, end_seq) = parse_start_end_id(&end, false).context("Parse end id")?;

    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::Xrange {
            k,
            start_ms,
            start_seq,
            end_ms,
            end_seq,
            sender: tx,
        })
        .await
        .context("Send XRRANGE request")?;

    let result = rx.await.context("Receive XRANGE result")?;

    match result {
        Ok(s) => {
            stream
                .write_all(to_string(&s).context("Serialize XRANGE result")?.as_bytes())
                .await
        }
        Err(e) => stream.write_all(format!("-{e}\r\n").as_bytes()).await,
    }
    .context("Send XRANGE result")
}

pub async fn handle_xread(
    args: &[&str],
    sender: &mut Sender<Command>,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    let (timeout, args) = if args[0].eq_ignore_ascii_case("BLOCK") {
        let t = args[1].parse::<u64>().context("Parse timeout")?;
        anyhow::ensure!(
            args.len() > 2 && args[2].eq_ignore_ascii_case("STREAMS"),
            "Expected STREAMS after BLOCK timeout"
        );
        (Some(t), &args[3..])
    } else if args[0].eq_ignore_ascii_case("STREAMS") {
        (None, &args[1..])
    } else {
        anyhow::bail!("XREAD requires the first argument to be 'streams' or 'block'");
    };

    anyhow::ensure!(
        args.len() % 2 == 0,
        "XREAD requires an even number of arguments"
    );

    let (k, ids) = args.split_at(args.len() / 2);

    let ids = ids
        .iter()
        .map(|id| parse_xread_id(id))
        .collect::<anyhow::Result<Vec<_>>>()?;

    let (tx, rx) = tokio::sync::oneshot::channel();

    sender
        .send(Command::Xread {
            block: timeout.is_some(),
            k: k.iter().map(|k| k.to_string()).collect(),
            ids,
            sender: tx,
        })
        .await
        .context("Send XREAD request")?;

    let result = if let Some(n) = timeout
        && n != 0
    {
        let duration = std::time::Duration::from_millis(timeout.unwrap());
        match tokio::time::timeout(duration, rx).await {
            Ok(v) => Some(v.context("Receive XREAD result")?),
            Err(_) => None,
        }
    } else {
        Some(rx.await.context("Receive XREAD result")?)
    };

    let response = match result {
        Some(res) => &to_string(&res).context("Serialize XREAD result")?,
        None => "*-1\r\n",
    };

    stream
        .write_all(response.as_bytes())
        .await
        .context("Send XREAD result")
}
