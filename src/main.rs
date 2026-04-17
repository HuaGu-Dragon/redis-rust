use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc::Sender,
};

use crate::{
    command::{Command, SetField, Ty},
    db::{DataType, DbValue, Stream},
    resp::ser::to_string,
};

mod command;
mod db;
mod resp;

type ListWaitQueue = VecDeque<tokio::sync::oneshot::Sender<anyhow::Result<Vec<String>>>>;

#[derive(Default)]
struct StreamWaiter {
    id: (usize, usize),
    sender:
        Arc<Mutex<Option<tokio::sync::oneshot::Sender<Vec<(String, Vec<(String, Vec<String>)>)>>>>>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379")
        .await
        .context("Bind listener")?;

    let (tx, mut rx) = tokio::sync::mpsc::channel(1024);

    tokio::spawn(async move {
        let mut cache: HashMap<String, DbValue> = HashMap::new();
        let mut blocked_list_client: HashMap<String, ListWaitQueue> = HashMap::new();
        let mut blocked_stream_client: HashMap<String, Vec<StreamWaiter>> = HashMap::new();

        while let Some(ty) = rx.recv().await {
            match ty {
                Command::Type { k, sender } => match cache.get(&k) {
                    Some(t) => match t.data {
                        DataType::String(_) => sender.send("string"),
                        DataType::List(_) => sender.send("list"),
                        DataType::Stream(_) => sender.send("stream"),
                    },
                    None => sender.send("none"),
                }
                .expect(""),
                Command::Get { arg, sender } => match cache.get(&arg) {
                    Some(s) => {
                        if let Some(expiry) = &s.expiry
                            && expiry <= &Instant::now()
                        {
                            cache.remove(&arg);
                            sender.send(Err(anyhow!(""))).expect("the receiver drop");
                        } else {
                            match s.data {
                                db::DataType::String(ref s) => {
                                    sender.send(Ok(s.clone())).expect("the receiver drop")
                                }
                                _ => todo!(),
                            }
                        }
                    }
                    None => sender.send(Err(anyhow!(""))).expect("the receiver drop"),
                },
                Command::Set {
                    k,
                    v,
                    field,
                    sender,
                } => {
                    let expiry = match field {
                        Some(SetField::EX(sec)) => {
                            Some(Instant::now() + Duration::from_secs(sec as u64))
                        }
                        Some(SetField::PX(millis)) => {
                            Some(Instant::now() + Duration::from_millis(millis as u64))
                        }
                        None => None,
                    };

                    cache.insert(
                        k,
                        DbValue {
                            data: DataType::String(v),
                            expiry,
                        },
                    );
                    sender.send(Ok(())).expect("the receiver drop");
                }
                Command::LPush { k, v, sender } => {
                    // TODO: avoid cloning
                    match cache.entry(k.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            match occupied_entry.get_mut().data {
                                DataType::List(ref mut array) => {
                                    array.reserve(v.len());

                                    for item in v {
                                        array.push_front(item);
                                    }

                                    sender.send(Ok(array.len())).expect("the receiver drop");
                                }
                                _ => todo!(),
                            }
                        }
                        Entry::Vacant(vacant_entry) => {
                            let mut array = VecDeque::with_capacity(v.len());

                            for item in v {
                                array.push_front(item);
                            }

                            sender.send(Ok(array.len())).expect("the receiver drop");

                            vacant_entry.insert(DbValue {
                                data: DataType::List(array),
                                expiry: None,
                            });
                        }
                    }

                    handle_list_waiters(
                        &mut cache
                            .get_mut(&k)
                            .expect("We know there must have a queue here")
                            .data,
                        &mut blocked_list_client,
                        &k,
                    );
                }
                Command::RPush { k, v, sender } => {
                    // TODO: avoid cloning
                    match cache.entry(k.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            match occupied_entry.get_mut().data {
                                DataType::List(ref mut array) => {
                                    array.extend(v);
                                    sender.send(Ok(array.len())).expect("the receiver drop");
                                }
                                _ => todo!(),
                            }
                        }
                        Entry::Vacant(vacant_entry) => {
                            let array = VecDeque::from(v);

                            sender.send(Ok(array.len())).expect("the receiver drop");

                            vacant_entry.insert(DbValue {
                                data: DataType::List(array),
                                expiry: None,
                            });
                        }
                    }

                    handle_list_waiters(
                        &mut cache
                            .get_mut(&k)
                            .expect("We know there must have a queue here")
                            .data,
                        &mut blocked_list_client,
                        &k,
                    );
                }
                Command::LRange {
                    k,
                    start,
                    end,
                    sender,
                } => match cache.get(&k) {
                    Some(v) => match v.data {
                        DataType::List(ref items) => {
                            let len = items.len() as isize;

                            let mut start_idx = if start < 0 {
                                items.len() as isize + start
                            } else {
                                start
                            };
                            let mut end_idx = if end < 0 {
                                items.len() as isize + end
                            } else {
                                end
                            };

                            if start_idx < 0 {
                                start_idx = 0
                            }
                            if end_idx >= len {
                                end_idx = len - 1
                            }

                            let result = if start_idx > end_idx || len == 0 {
                                vec![]
                            } else {
                                let start = start_idx as usize;
                                let end = end_idx as usize;
                                let range = items.iter().skip(start).take(end - start + 1);

                                range.cloned().collect()
                            };
                            sender.send(Ok(result)).expect("the receiver drop");
                        }
                        _ => todo!(),
                    },
                    None => sender.send(Ok(vec![])).expect("the receiver drop"),
                },
                Command::LPop { k, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::List(ref mut items) => {
                            let item = items.pop_front();
                            if let Some(s) = item {
                                sender.send(Ok(s))
                            } else {
                                sender.send(Err(anyhow!("")))
                            }
                            .expect("the receiver drop")
                        }
                        _ => todo!(),
                    },
                    Entry::Vacant(_) => sender.send(Err(anyhow!(""))).expect("the receiver drop"),
                },
                Command::LPopMultiple { k, n, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::List(ref mut items) => {
                            let poped = n.min(items.len()).max(0);

                            let items = items.drain(..poped).collect();
                            sender.send(Ok(items)).expect("the receiver drop");
                        }
                        _ => todo!(),
                    },
                    Entry::Vacant(_) => sender.send(Err(anyhow!(""))).expect("the receiver drop"),
                },
                Command::Blpop { k, sender } => match cache.entry(k.clone()) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::List(ref mut items) => {
                            let item = items.pop_front();
                            if let Some(s) = item {
                                sender.send(Ok(vec![k, s])).expect("the receiver drop")
                            } else {
                                blocked_list_client.entry(k).or_default().push_back(sender);
                            }
                        }
                        _ => todo!(),
                    },
                    Entry::Vacant(_) => blocked_list_client.entry(k).or_default().push_back(sender),
                },
                Command::LLen { k, sender } => match cache.get(&k) {
                    Some(v) => match v.data {
                        DataType::List(ref items) => {
                            sender.send(Ok(items.len())).expect("the receiver drop");
                        }
                        _ => todo!(),
                    },
                    None => sender.send(Ok(0)).expect("the receiver drop"),
                },
                Command::Xadd {
                    k,
                    ms,
                    seq,
                    fields,
                    sender,
                } =>
                // TODO: avoid cloning
                {
                    match cache.entry(k.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            match occupied_entry.get_mut().data {
                                DataType::Stream(ref mut stream) => {
                                    match stream.insert(ms, seq, fields) {
                                        Ok(id) => {
                                            handle_stream_waiters(
                                                stream,
                                                &mut blocked_stream_client,
                                                &k[..],
                                            );

                                            sender.send(Ok(format!("{}-{}", id.ms(), id.seq())))
                                        }
                                        Err(e) => sender.send(Err(e)),
                                    }
                                    .expect("the receiver drop")
                                }
                                _ => todo!(),
                            }
                        }
                        Entry::Vacant(vacant_entry) => match Stream::first(ms, seq, fields) {
                            Ok(data) => {
                                let msg = sender.send(Ok(format!(
                                    "{}-{}",
                                    data.last_id().ms(),
                                    data.last_id().seq()
                                )));

                                handle_stream_waiters(&data, &mut blocked_stream_client, &k[..]);

                                vacant_entry.insert(DbValue {
                                    data: DataType::Stream(data),
                                    expiry: None,
                                });

                                msg
                            }
                            Err(s) => sender.send(Err(s)),
                        }
                        .expect("the receiver drop"),
                    }
                }
                Command::Xrange {
                    k,
                    start_ms,
                    start_seq,
                    end_ms,
                    end_seq,
                    sender,
                } => match cache.get_mut(&k) {
                    Some(DbValue {
                        data: DataType::Stream(stream),
                        ..
                    }) => {
                        let res = stream.query(start_ms, start_seq, end_ms, end_seq);
                        sender.send(Ok(res)).expect("the receiver drop");
                    }
                    _ => todo!(),
                },
                Command::Xread {
                    block,
                    k,
                    ids,
                    sender,
                } => {
                    let results = k
                        .iter()
                        .zip(ids.iter())
                        .filter_map(|(key, &id)| {
                            let (ms, seq) = id?;
                            let entries = match cache.get_mut(key) {
                                Some(DbValue {
                                    data: DataType::Stream(stream),
                                    ..
                                }) => {
                                    // seq is inclusive, so we need to add 1 to make it exclusive
                                    stream.query(ms, seq.saturating_add(1), usize::MAX, usize::MAX)
                                }
                                _ => return None,
                            };
                            if !entries.is_empty() {
                                Some((key.clone(), entries))
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>();

                    if !block || !results.is_empty() {
                        let _ = sender.send(results);
                    } else {
                        let sender = Arc::new(Mutex::new(Some(sender)));

                        for (key, id) in k.into_iter().zip(ids.into_iter()) {
                            let id = if let Some(id) = id {
                                (id.0, id.1.saturating_add(1))
                            } else {
                                match cache.get(&key) {
                                    Some(DbValue {
                                        data: DataType::Stream(stream),
                                        ..
                                    }) => {
                                        let id = stream.last_id();
                                        (id.ms(), id.seq().saturating_add(1))
                                    }
                                    _ => (0, 0),
                                }
                            };

                            blocked_stream_client
                                .entry(key)
                                .or_default()
                                .push(StreamWaiter {
                                    id,
                                    sender: sender.clone(),
                                });
                        }
                    }
                }
            };
        }
    });

    loop {
        let (socket, _) = listener.accept().await.context("Accept connection")?;

        tokio::spawn(handle(socket, tx.clone()));
    }
}

fn handle_list_waiters(
    cache: &mut DataType,
    blocked_clients: &mut HashMap<String, ListWaitQueue>,
    k: &str,
) {
    match cache {
        DataType::List(items) => {
            if let Some(queue) = blocked_clients.get_mut(k) {
                while let Some(waiter_tx) = queue.pop_front() {
                    let Some(item) = items.pop_front() else { break };

                    if waiter_tx
                        .send(Ok(vec![k.to_string(), item.clone()]))
                        .is_err()
                    {
                        items.push_front(item);
                        continue;
                    } else {
                        break;
                    }
                }

                if queue.is_empty() {
                    blocked_clients.remove(k);
                }
            }
        }
        _ => todo!(),
    }
}

fn handle_stream_waiters(
    stream: &Stream,
    blocked_clients: &mut HashMap<String, Vec<StreamWaiter>>,
    k: &str,
) {
    if let Some(waiters) = blocked_clients.get_mut(k) {
        waiters.retain(|waiter| {
            let mut sender_guard = waiter.sender.lock().unwrap();

            if sender_guard.is_none() {
                return false;
            }

            let (ms, seq) = waiter.id;

            let entries = stream.query(ms, seq, usize::MAX, usize::MAX);

            if !entries.is_empty() {
                if let Some(sender) = sender_guard.take() {
                    let _ = sender.send(vec![(k.to_string(), entries)]);
                }
                false
            } else {
                true
            }
        });

        if waiters.is_empty() {
            blocked_clients.remove(k);
        }
    }
}

async fn handle(mut stream: TcpStream, sender: Sender<Command>) -> anyhow::Result<()> {
    let mut buf = [0; 1024];
    loop {
        let n = stream
            .read(&mut buf[..])
            .await
            .context("Read content to buffer")?;

        if n == 0 {
            break Ok(());
        }

        let ty = resp::de::from_str(
            std::str::from_utf8(&buf[..n]).context("Parse raw u8 array into utf8")?,
        )
        .context("Parse resp")?;

        match ty {
            Ty::String(s) => match s {
                ping if ping.eq_ignore_ascii_case("PING") => {
                    stream.write_all(b"+PONG\r\n").await.context("Send PONG")?
                }
                _ => todo!(),
            },
            Ty::Array(items) => match items.as_slice() {
                [com] => match com {
                    ping if ping.eq_ignore_ascii_case("PING") => {
                        stream.write_all(b"+PONG\r\n").await.context("Send PONG")?
                    }
                    _ => todo!(),
                },
                [com, arg1] => match com {
                    echo if echo.eq_ignore_ascii_case("ECHO") => stream
                        .write_all(to_string(arg1).context("Serialize ECHO result")?.as_bytes())
                        .await
                        .context("Send echo")?,
                    get if get.eq_ignore_ascii_case("GET") => {
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        sender
                            .send(Command::Get {
                                arg: arg1.to_string(),
                                sender: tx,
                            })
                            .await
                            .context("Send GET request")?;

                        let result = rx.await.context("Receive GET result")?;

                        if let Ok(s) = result {
                            stream
                                .write_all(
                                    to_string(&s).context("Serialize GET result")?.as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send Get result")?;
                    }
                    lpop if lpop.eq_ignore_ascii_case("LPOP") => {
                        let (tx, rx) = tokio::sync::oneshot::channel();

                        sender
                            .send(Command::LPop {
                                k: arg1.to_string(),
                                sender: tx,
                            })
                            .await
                            .context("Send LPOP request")?;

                        let result = rx.await.context("Receive LPOP result")?;

                        if let Ok(s) = result {
                            stream
                                .write_all(
                                    to_string(&s).context("Serialize LPOP result")?.as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send LPOP result")?;
                    }

                    llen if llen.eq_ignore_ascii_case("LLEN") => {
                        let (tx, rx) = tokio::sync::oneshot::channel();

                        sender
                            .send(Command::LLen {
                                k: arg1.to_string(),
                                sender: tx,
                            })
                            .await
                            .context("Send LLEN request")?;

                        let result = rx.await.context("Receive LLEN result")??;

                        stream
                            .write_all(
                                to_string(&result)
                                    .context("Serialize LLEN result")?
                                    .as_bytes(),
                            )
                            .await
                            .context("Send LLEN result")?;
                    }
                    ty if ty.eq_ignore_ascii_case("TYPE") => {
                        let (tx, rx) = tokio::sync::oneshot::channel();

                        sender
                            .send(Command::Type {
                                k: arg1.to_string(),
                                sender: tx,
                            })
                            .await
                            .context("Send TYPE request")?;

                        let result = rx.await.context("Receive TYPE result")?;

                        stream
                            .write_all(format!("+{result}\r\n").as_bytes())
                            .await
                            .context("Send TYPE result")?;
                    }
                    _ => todo!(),
                },
                [com, args @ ..] => match com {
                    set if set.eq_ignore_ascii_case("SET") => {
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
                            .send(Command::Set {
                                k,
                                v,
                                field,
                                sender: tx,
                            })
                            .await
                            .context("Send SET request")?;

                        let result = rx.await.context("Receive SET result")?;

                        if result.is_ok() {
                            stream.write_all("+OK\r\n".as_bytes()).await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send SET result")?;
                    }
                    lpush if lpush.eq_ignore_ascii_case("LPUSH") => {
                        let mut args = args.iter();

                        let k = args.next().context("Parse key")?.to_string();

                        // TODO: Ty should require be a string, not check here
                        let v = args.map(|s| s.to_string()).collect();

                        let (tx, rx) = tokio::sync::oneshot::channel();
                        sender
                            .send(Command::LPush { k, v, sender: tx })
                            .await
                            .context("Send LPUSH request")?;

                        let result = rx.await.context("Receive LPUSH result")?;

                        if let Ok(result) = result {
                            stream
                                .write_all(
                                    to_string(&result)
                                        .context("Serialize LPUSH result")?
                                        .as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send LPUSH result")?;
                    }
                    rpush if rpush.eq_ignore_ascii_case("RPUSH") => {
                        let mut args = args.iter();

                        let k = args.next().context("Parse key")?.to_string();

                        // TODO: Ty should require be a string, not check here
                        let v = args.map(|s| s.to_string()).collect();

                        let (tx, rx) = tokio::sync::oneshot::channel();
                        sender
                            .send(Command::RPush { k, v, sender: tx })
                            .await
                            .context("Send RPUSH request")?;

                        let result = rx.await.context("Receive RPUSH result")?;

                        if let Ok(result) = result {
                            stream
                                .write_all(
                                    to_string(&result)
                                        .context("Serialize RPUSH result")?
                                        .as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send RPUSH result")?;
                    }
                    lrange if lrange.eq_ignore_ascii_case("LRANGE") => {
                        let mut args = args.iter();

                        let k = args.next().context("Parse key")?.to_string();
                        let start = args.next().context("Parse value")?.to_string();
                        let start = start.parse::<isize>().context("Parse start")?;

                        let end = args.next().context("Parse value")?.to_string();
                        let end = end.parse::<isize>().context("Parse start")?;

                        let (tx, rx) = tokio::sync::oneshot::channel();

                        sender
                            .send(Command::LRange {
                                k,
                                start,
                                end,
                                sender: tx,
                            })
                            .await
                            .context("Send LRANGE request")?;

                        let result = rx.await.context("Receive LRANGE result")??;

                        stream
                            .write_all(
                                to_string(&result)
                                    .context("Serialize LRANGE result")?
                                    .as_bytes(),
                            )
                            .await
                            .context("Send LRANGE result")?;
                    }
                    lpop if lpop.eq_ignore_ascii_case("LPOP") => {
                        let mut args = args.iter();

                        let k = args.next().context("Parse key")?.to_string();
                        let n = args.next().context("Parse value")?.to_string();
                        let n = n.parse::<usize>().context("Parse n")?;

                        let (tx, rx) = tokio::sync::oneshot::channel();

                        sender
                            .send(Command::LPopMultiple { k, n, sender: tx })
                            .await
                            .context("Send LPOP request")?;

                        let result = rx.await.context("Receive LPOP result")?;

                        if let Ok(s) = result {
                            stream
                                .write_all(
                                    to_string(&s).context("Serialize LPOP result")?.as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send LPOP result")?;
                    }
                    blpop if blpop.eq_ignore_ascii_case("BLPOP") => {
                        let mut args = args.iter();

                        let k = args.next().context("Parse key")?.to_string();
                        let n = args.next().context("Parse value")?.to_string();
                        let n = n.parse::<f64>().context("Parse n")?;

                        let (tx, rx) = tokio::sync::oneshot::channel();

                        sender
                            .send(Command::Blpop { k, sender: tx })
                            .await
                            .context("Send BLPOP request")?;

                        let result = if n == 0.0 {
                            rx.await.context("Receive BLPOP result")?
                        } else {
                            let duration = std::time::Duration::from_secs_f64(n);
                            match tokio::time::timeout(duration, rx).await {
                                Ok(v) => v.context("Receive BLPOP result")?,
                                Err(_) => Err(anyhow!("did not receive value in time")),
                            }
                        };

                        if let Ok(s) = result {
                            stream
                                .write_all(
                                    to_string(&s).context("Serialize BLPOP result")?.as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("*-1\r\n".as_bytes()).await
                        }
                        .context("Send BLPOP result")?;
                    }
                    xadd if xadd.eq_ignore_ascii_case("XADD") => {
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
                                    .write_all(
                                        to_string(&s).context("Serialize XADD result")?.as_bytes(),
                                    )
                                    .await
                            }
                            Err(e) => stream.write_all(format!("-{e}\r\n").as_bytes()).await,
                        }
                        .context("Send XADD result")?;
                    }
                    xrange if xrange.eq_ignore_ascii_case("XRANGE") => {
                        let mut args = args.iter();

                        let k = args.next().context("Parse key")?.to_string();

                        let start = args.next().context("Parse start")?.to_string();
                        let end = args.next().context("Parse end")?.to_string();

                        let (start_ms, start_seq) =
                            parse_start_end_id(&start, true).context("Parse start id")?;
                        let (end_ms, end_seq) =
                            parse_start_end_id(&end, false).context("Parse end id")?;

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
                                    .write_all(
                                        to_string(&s)
                                            .context("Serialize XRANGE result")?
                                            .as_bytes(),
                                    )
                                    .await
                            }
                            Err(e) => stream.write_all(format!("-{e}\r\n").as_bytes()).await,
                        }
                        .context("Send XRANGE result")?;
                    }
                    xread if xread.eq_ignore_ascii_case("XREAD") => {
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
                            anyhow::bail!(
                                "XREAD requires the first argument to be 'streams' or 'block'"
                            );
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
                            .context("Send XREAD result")?;
                    }
                    _ => todo!(),
                },
                _ => todo!(),
            },
        }
    }
}

fn parse_id(id: &str) -> anyhow::Result<(usize, Option<usize>)> {
    if id == "*" {
        Ok((
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .context("Get System Time")?
                .as_millis() as usize,
            None,
        ))
    } else {
        let (ms, seq) = id.split_once('-').context("Invalid XADD id format")?;

        let ms = if ms == "*" {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .context("Get System Timme")?
                .as_millis() as usize
        } else {
            ms.parse().context("Parse ms")?
        };

        let seq = if seq == "*" {
            None
        } else {
            Some(seq.parse().context("Parse seq")?)
        };

        Ok((ms, seq))
    }
}

fn parse_start_end_id(id: &str, is_start: bool) -> anyhow::Result<(usize, usize)> {
    if id == "-" && is_start {
        Ok((0, 0))
    } else if id == "+" && !is_start {
        Ok((usize::MAX, usize::MAX))
    } else if id == "-" || id == "+" {
        anyhow::bail!("Invalid ID: {} with is_start={}", id, is_start)
    } else {
        let (ms, seq) = id
            .split_once('-')
            .unwrap_or(if is_start { (id, "0") } else { (id, "*") });

        let ms = ms.parse().context("Parse ms")?;
        let seq = if seq == "*" {
            usize::MAX
        } else {
            seq.parse().context("Parse seq")?
        };

        Ok((ms, seq))
    }
}

fn parse_xread_id(id: &str) -> anyhow::Result<Option<(usize, usize)>> {
    if id == "$" {
        return Ok(None);
    }
    let Some((ms, seq)) = id.split_once('-') else {
        anyhow::bail!("Invalid ID: {}", id)
    };

    let ms = ms.parse().context("Parse ms")?;
    let seq = seq.parse().context("Parse seq")?;

    Ok(Some((ms, seq)))
}
