use std::{
    borrow::Cow,
    collections::{HashMap, VecDeque, hash_map::Entry},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::Context;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc::Sender,
};

use crate::{
    command::{Command, ParseCommand, SetField, Ty},
    db::{DataType, DbValue, Stream},
    resp::ser::to_string,
};

mod command;
mod common;
mod db;
mod list;
mod resp;
mod stream;
mod transactions;

type ListWaitQueue = VecDeque<tokio::sync::oneshot::Sender<Cow<'static, str>>>;

#[derive(Default)]
struct StreamWaiter {
    id: (usize, usize),
    sender: Arc<Mutex<Option<tokio::sync::oneshot::Sender<Cow<'static, str>>>>>,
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
            let Command { inner: ty, sender } = ty;
            match ty {
                ParseCommand::Incr { k } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        // TODO: codecrafter recently only support rust 1.94.1
                        // DataType::String(ref mut s) if let Ok(i) = s.parse::<usize>() => {
                        //     let i = i + 1;
                        //     *s = format!("{i}");
                        //     sender.send(Ok(i))
                        // }
                        DataType::String(ref mut s) => {
                            if let Ok(i) = s.parse::<usize>() {
                                let i = i + 1;
                                *s = format!("{i}");
                                sender.send(to_string(&i).expect("Serialize INCR result").into())
                            } else {
                                sender
                                    .send("-ERR value is not an integer or out of range\r\n".into())
                            }
                        }
                        _ => sender.send("-ERR value is not an integer or out of range\r\n".into()),
                    },
                    Entry::Vacant(vacant_entry) => {
                        vacant_entry.insert(DbValue {
                            data: DataType::String("1".to_string()),
                            expiry: None,
                        });
                        sender.send(":1\r\n".into())
                    }
                }
                .expect("the receiver drop"),
                ParseCommand::Type { k } => match cache.get(&k) {
                    Some(t) => match t.data {
                        DataType::String(_) => sender.send("+string\r\n".into()),
                        DataType::List(_) => sender.send("+list\r\n".into()),
                        DataType::Stream(_) => sender.send("+stream\r\n".into()),
                    },
                    None => sender.send("+none\r\n".into()),
                }
                .expect(""),
                ParseCommand::Get { k } => match cache.get(&k) {
                    Some(s) => {
                        if let Some(expiry) = &s.expiry
                            && expiry <= &Instant::now()
                        {
                            cache.remove(&k);
                            sender.send("$-1\r\n".into()).expect("the receiver drop");
                        } else {
                            match s.data {
                                db::DataType::String(ref s) => sender
                                    .send(to_string(&s).expect("Serialize GET result").into())
                                    .expect("the receiver drop"),
                                _ => todo!(),
                            }
                        }
                    }
                    None => sender.send("$-1\r\n".into()).expect("the receiver drop"),
                },
                ParseCommand::Set { k, v, field } => {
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

                    // NOTE: if err return $-1\r\n, recently not needed
                    sender.send("+OK\r\n".into()).expect("the receiver drop");
                }
                ParseCommand::LPush { k, v } => {
                    // TODO: avoid cloning
                    match cache.entry(k.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            match occupied_entry.get_mut().data {
                                DataType::List(ref mut array) => {
                                    array.reserve(v.len());

                                    for item in v {
                                        array.push_front(item);
                                    }

                                    sender
                                        .send(
                                            to_string(&array.len())
                                                .expect("Serialize LPUSH result")
                                                .into(),
                                        )
                                        .expect("the receiver drop");
                                }
                                _ => todo!(),
                            }
                        }
                        Entry::Vacant(vacant_entry) => {
                            let mut array = VecDeque::with_capacity(v.len());

                            for item in v {
                                array.push_front(item);
                            }

                            sender
                                .send(
                                    to_string(&array.len())
                                        .expect("Serialize LPUSH result")
                                        .into(),
                                )
                                .expect("the receiver drop");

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
                ParseCommand::RPush { k, v } => {
                    // TODO: avoid cloning
                    match cache.entry(k.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            match occupied_entry.get_mut().data {
                                DataType::List(ref mut array) => {
                                    array.extend(v);

                                    sender
                                        .send(
                                            to_string(&array.len())
                                                .expect("Serialize RPUSH result")
                                                .into(),
                                        )
                                        .expect("the receiver drop");
                                }
                                _ => todo!(),
                            }
                        }
                        Entry::Vacant(vacant_entry) => {
                            let array = VecDeque::from(v);

                            sender
                                .send(
                                    to_string(&array.len())
                                        .expect("Serialize RPUSH result")
                                        .into(),
                                )
                                .expect("the receiver drop");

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
                ParseCommand::LRange { k, start, end } => match cache.get(&k) {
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
                            sender
                                .send(to_string(&result).expect("Serialize LRANGE result").into())
                                .expect("the receiver drop");
                        }
                        _ => todo!(),
                    },
                    None => sender.send("*0\r\n".into()).expect("the receiver drop"),
                },
                ParseCommand::LPop { k } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::List(ref mut items) => {
                            let item = items.pop_front();
                            if let Some(s) = item {
                                sender.send(to_string(&s).expect("Serialize LPOP result").into())
                            } else {
                                sender.send("$-1\r\n".into())
                            }
                            .expect("the receiver drop")
                        }
                        _ => todo!(),
                    },
                    Entry::Vacant(_) => sender.send("$-1\r\n".into()).expect("the receiver drop"),
                },
                ParseCommand::LPopMultiple { k, n } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::List(ref mut items) => {
                            let poped = n.min(items.len());

                            let items = items.drain(..poped).collect::<Vec<_>>();
                            sender
                                .send(to_string(&items).expect("Serialize LPOP result").into())
                                .expect("the receiver drop");
                        }
                        _ => todo!(),
                    },
                    Entry::Vacant(_) => sender.send("*-1\r\n".into()).expect("the receiver drop"),
                },
                ParseCommand::Blpop { k } => match cache.entry(k.clone()) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::List(ref mut items) => {
                            let item = items.pop_front();
                            if let Some(s) = item {
                                sender
                                    .send(
                                        to_string(&[k, s]).expect("Serialize BLPOP result").into(),
                                    )
                                    .expect("the receiver drop")
                            } else {
                                blocked_list_client.entry(k).or_default().push_back(sender);
                            }
                        }
                        _ => todo!(),
                    },
                    Entry::Vacant(_) => blocked_list_client.entry(k).or_default().push_back(sender),
                },
                ParseCommand::LLen { k } => match cache.get(&k) {
                    Some(v) => match v.data {
                        DataType::List(ref items) => {
                            sender
                                .send(
                                    to_string(&items.len())
                                        .expect("Serialize LLEN result")
                                        .into(),
                                )
                                .expect("the receiver drop");
                        }
                        _ => todo!(),
                    },
                    None => sender.send(":0\r\n".into()).expect("the receiver drop"),
                },
                ParseCommand::Xadd { k, ms, seq, fields } =>
                // TODO: avoid cloning
                {
                    match cache.entry(k.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            match occupied_entry.get_mut().data {
                                DataType::Stream(ref mut stream) => match stream
                                    .insert(ms, seq, fields)
                                {
                                    Ok(id) => {
                                        handle_stream_waiters(
                                            stream,
                                            &mut blocked_stream_client,
                                            &k[..],
                                        );

                                        sender.send(
                                            to_string(&format_args!("{}-{}", id.ms(), id.seq()))
                                                .expect("Serialize XADD result")
                                                .into(),
                                        )
                                    }
                                    Err(e) => sender.send(format!("-{e}\r\n").into()),
                                }
                                .expect("the receiver drop"),
                                _ => todo!(),
                            }
                        }
                        Entry::Vacant(vacant_entry) => match Stream::first(ms, seq, fields) {
                            Ok(data) => {
                                let msg = sender.send(
                                    to_string(&format_args!(
                                        "{}-{}",
                                        data.last_id().ms(),
                                        data.last_id().seq()
                                    ))
                                    .expect("Serialize XADD result")
                                    .into(),
                                );

                                handle_stream_waiters(&data, &mut blocked_stream_client, &k[..]);

                                vacant_entry.insert(DbValue {
                                    data: DataType::Stream(data),
                                    expiry: None,
                                });

                                msg
                            }
                            Err(s) => sender.send(format!("-{s}\r\n").into()),
                        }
                        .expect("the receiver drop"),
                    }
                }
                ParseCommand::Xrange {
                    k,
                    start_ms,
                    start_seq,
                    end_ms,
                    end_seq,
                } => match cache.get_mut(&k) {
                    Some(DbValue {
                        data: DataType::Stream(stream),
                        ..
                    }) => {
                        let res = stream.query(start_ms, start_seq, end_ms, end_seq);
                        sender
                            .send(to_string(&res).expect("Serialize XRANGE result").into())
                            .expect("the receiver drop");
                    }
                    _ => todo!(),
                },
                ParseCommand::Xread { block, k, ids } => {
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
                        let _ = sender
                            .send(to_string(&results).expect("Serialize XREAD result").into());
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
                        .send(
                            to_string(&[k, &item])
                                .expect("Serialize BLPOP result")
                                .into(),
                        )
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
                    let _ = sender.send(
                        to_string(&[(k, entries)])
                            .expect("Serialize XREAD result")
                            .into(),
                    );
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

async fn handle(mut stream: TcpStream, mut sender: Sender<Command>) -> anyhow::Result<()> {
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
                        common::handler::handle_get(arg1, &mut sender, &mut stream).await?;
                    }
                    lpop if lpop.eq_ignore_ascii_case("LPOP") => {
                        crate::list::handler::handle_lpop(arg1, &mut sender, &mut stream)
                            .await
                            .context("handle LPOP")?
                    }
                    llen if llen.eq_ignore_ascii_case("LLEN") => {
                        crate::list::handler::handle_len(arg1, &mut sender, &mut stream)
                            .await
                            .context("handle LLEN")?
                    }
                    ty if ty.eq_ignore_ascii_case("TYPE") => {
                        crate::common::handler::handle_ty(arg1, &mut sender, &mut stream)
                            .await
                            .context("handle TYPE")?;
                    }
                    incr if incr.eq_ignore_ascii_case("INCR") => {
                        crate::transactions::handler::handle_incr(arg1, &mut sender, &mut stream)
                            .await
                            .context("handle INCR")?;
                    }
                    _ => todo!(),
                },
                [com, args @ ..] => match com {
                    set if set.eq_ignore_ascii_case("SET") => {
                        crate::common::handler::handle_set(args, &mut sender, &mut stream)
                            .await
                            .context("handle SET")?;
                    }
                    lpush if lpush.eq_ignore_ascii_case("LPUSH") => {
                        crate::list::handler::handle_lpush(args, &mut sender, &mut stream)
                            .await
                            .context("handle LPUSH")?;
                    }
                    rpush if rpush.eq_ignore_ascii_case("RPUSH") => {
                        crate::list::handler::handle_rpush(args, &mut sender, &mut stream)
                            .await
                            .context("handle RPUSH")?;
                    }
                    lrange if lrange.eq_ignore_ascii_case("LRANGE") => {
                        crate::list::handler::handle_lrange(args, &mut sender, &mut stream)
                            .await
                            .context("handle LRANGE")?;
                    }
                    lpop if lpop.eq_ignore_ascii_case("LPOP") => {
                        crate::list::handler::handle_lpop_multi(args, &mut sender, &mut stream)
                            .await
                            .context("handle LPOP")?;
                    }
                    blpop if blpop.eq_ignore_ascii_case("BLPOP") => {
                        crate::list::handler::handle_blpop(args, &mut sender, &mut stream)
                            .await
                            .context("handle LPOP")?;
                    }
                    xadd if xadd.eq_ignore_ascii_case("XADD") => {
                        crate::stream::handler::handle_xadd(args, &mut sender, &mut stream)
                            .await
                            .context("handle XADD")?
                    }
                    xrange if xrange.eq_ignore_ascii_case("XRANGE") => {
                        crate::stream::handler::handle_xrange(args, &mut sender, &mut stream)
                            .await
                            .context("handle XRANGE")?
                    }
                    xread if xread.eq_ignore_ascii_case("XREAD") => {
                        crate::stream::handler::handle_xread(args, &mut sender, &mut stream)
                            .await
                            .context("handle XREAD")?
                    }
                    _ => todo!(),
                },
                _ => todo!(),
            },
        }
    }
}
