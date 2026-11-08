use std::{
    borrow::Cow,
    collections::{HashMap, VecDeque, hash_map::Entry},
    path::PathBuf,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant, SystemTime},
};

use anyhow::Context;
use futures_util::StreamExt;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc::Sender,
};
use tokio_util::codec::FramedRead;

use crate::{
    channel::Subscriptions,
    command::{Command, ParseCommand, SetField, handler::RESP_ID},
    db::{DataType, DbValue, Stream, ZSet},
    decoder::CommandDecoder,
    resp::ser::to_string,
};

use clap::Parser;

mod channel;
mod command;
mod db;
mod decoder;
mod rdb;
mod resp;
mod server;
mod stream;

pub const EMPTY_RDB: &[u8] = include_bytes!("empty.rdb");
type ListWaitQueue = VecDeque<tokio::sync::oneshot::Sender<Cow<'static, str>>>;

#[derive(Default)]
struct StreamWaiter {
    id: (usize, usize),
    sender: Arc<Mutex<Option<tokio::sync::oneshot::Sender<Cow<'static, str>>>>>,
}

#[derive(Parser)]
struct Cli {
    #[arg(short, long, default_value = "6379")]
    port: u16,
    #[arg(short, long)]
    replicaof: Option<String>,
    #[arg(long, default_value = "/tmp/redis-data")]
    dir: PathBuf,
    #[arg(long, default_value = "rdbfile")]
    dbfilename: PathBuf,
}

static CLI: LazyLock<Cli> = LazyLock::new(Cli::parse);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");

    let state = std::sync::Arc::new(server::ServerState::new());

    let listener = TcpListener::bind(("127.0.0.1", CLI.port))
        .await
        .context("Bind listener")?;

    let (tx, mut rx) = tokio::sync::mpsc::channel(1024);

    tokio::spawn(handle_child(
        CLI.replicaof.as_deref(),
        tx.clone(),
        state.clone(),
    ));

    let mut initial_cache: HashMap<String, DbValue> = HashMap::new();
    let rdb_path = CLI.dir.join(&CLI.dbfilename);
    if tokio::fs::try_exists(&rdb_path).await.unwrap_or(false) {
        let rdb = rdb::Rdb::new(&rdb_path).await.context("Load RDB file")?;
        let (now_sys, now) = (SystemTime::now(), Instant::now());

        for (key, entry) in rdb.data {
            let expiry = entry.expiry.map(|at| match at.duration_since(now_sys) {
                Ok(remaining) => now + remaining,
                // Already expired; GET removes it lazily.
                Err(_) => now,
            });

            initial_cache.insert(
                key,
                DbValue {
                    data: DataType::String(entry.value),
                    expiry,
                },
            );
        }
    }

    tokio::spawn(async move {
        let mut cache = initial_cache;
        let mut blocked_list_client: HashMap<String, ListWaitQueue> = HashMap::new();
        let mut blocked_stream_client: HashMap<String, Vec<StreamWaiter>> = HashMap::new();

        while let Some(ty) = rx.recv().await {
            let Command {
                inner: ty, sender, ..
            } = ty;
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
                        DataType::SortedSet(_) => sender.send("+zset\r\n".into()),
                    },
                    None => sender.send("+none\r\n".into()),
                }
                .expect("the receiver drop"),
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
                ParseCommand::Blpop { k, .. } => match cache.entry(k.clone()) {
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
                ParseCommand::Xread { timeout, k, ids } => {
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

                    if timeout.is_none() || !results.is_empty() {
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
                ParseCommand::Keys { k } => {
                    // In this stage, we only support matching all keys with "*"
                    assert_eq!(k, "*");
                    let values = cache.keys().collect::<Vec<_>>();
                    sender
                        .send(to_string(&values).expect("Serialization keys").into())
                        .expect("the receiver drop");
                }
                ParseCommand::ZADD { k, score, member } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => {
                        match &mut occupied_entry.get_mut().data {
                            DataType::String(_) => todo!(),
                            DataType::List(_) => todo!(),
                            DataType::Stream(_) => todo!(),
                            DataType::SortedSet(zset) => {
                                zset.insert(score, member);
                            }
                        }

                        sender
                            .send(to_string(&1usize).expect("Serialization keys").into())
                            .expect("the receiver drop");
                    }
                    Entry::Vacant(vacant_entry) => {
                        vacant_entry.insert(DbValue {
                            data: DataType::SortedSet(ZSet::from((score, member))),
                            expiry: None,
                        });

                        sender
                            .send(to_string(&1usize).expect("Serialization keys").into())
                            .expect("the receiver drop");
                    }
                },
                _ => unreachable!(),
            };
        }
    });

    loop {
        let (socket, _) = listener.accept().await.context("Accept connection")?;

        tokio::spawn(handle(socket, tx.clone(), state.clone()));
    }
}

async fn handle_child(
    replicaof: Option<&str>,
    tx: Sender<Command>,
    state: std::sync::Arc<crate::server::ServerState>,
) -> anyhow::Result<()> {
    if let Some(replicaof) = replicaof {
        let (address, port) = replicaof
            .split_once(' ')
            .context("Unexpected replicaof format, expected `address port`")?;
        let port = port
            .parse()
            .with_context(|| format!("Unvalid port: `{port}`"))?;

        let master = TcpStream::connect((address, port))
            .await
            .context("Connect to master")?;

        // Use BufReader to properly manage buffering
        let mut reader = BufReader::new(master);
        let mut buf = Vec::new();

        // Send PING
        reader
            .get_mut()
            .write_all(b"*1\r\n$4\r\nPING\r\n")
            .await
            .context("Send PING to master")?;
        reader
            .get_mut()
            .flush()
            .await
            .context("Flush PING to master")?;

        buf.clear();
        reader
            .read_until(b'\n', &mut buf)
            .await
            .context("Read PONG from master")?;

        // Send REPLCONF listening-port
        reader
            .get_mut()
            .write_all(
                to_string(&["REPLCONF", "listening-port", &format!("{}", CLI.port)])
                    .context("Serialize REPLCONF listening-port")?
                    .as_bytes(),
            )
            .await
            .context("Send REPLCONF listening-port to master")?;
        reader
            .get_mut()
            .flush()
            .await
            .context("Flush REPLCONF to master")?;

        buf.clear();
        reader
            .read_until(b'\n', &mut buf)
            .await
            .context("Read OK from master")?;

        // Send REPLCONF capa
        reader
            .get_mut()
            .write_all(
                to_string(&["REPLCONF", "capa", "psync2"])
                    .context("Serialize REPLCONF capa")?
                    .as_bytes(),
            )
            .await
            .context("Send REPLCONF capa to master")?;
        reader
            .get_mut()
            .flush()
            .await
            .context("Flush REPLCONF to master")?;

        buf.clear();
        reader
            .read_until(b'\n', &mut buf)
            .await
            .context("Read OK from master")?;

        // Send PSYNC
        reader
            .get_mut()
            .write_all(
                to_string(&["PSYNC", "?", "-1"])
                    .context("Serialize PSYNC")?
                    .as_bytes(),
            )
            .await
            .context("Send PSYNC to master")?;
        reader
            .get_mut()
            .flush()
            .await
            .context("Flush PSYNC to master")?;

        // Read FULLRESYNC line
        buf.clear();
        reader
            .read_until(b'\n', &mut buf)
            .await
            .context("Read FULLRESYNC from master")?;

        // Read RDB size line
        buf.clear();
        reader
            .read_until(b'\n', &mut buf)
            .await
            .context("Read RDB size from master")?;

        let size_str = std::str::from_utf8(&buf)
            .context("Invalid UTF-8 in RDB size")?
            .trim_matches(|c: char| c == '$' || c == '\r' || c == '\n');
        let rdb_size: usize = size_str
            .parse()
            .with_context(|| format!("Invalid RDB size: {size_str}"))?;

        // Read RDB data (and discard it)
        let mut rdb_buf = vec![0u8; rdb_size];
        reader
            .read_exact(&mut rdb_buf)
            .await
            .context("Read RDB data from master")?;

        // Now handle subsequent commands from the master
        handle_replica(reader, tx, state)
            .await
            .context("Handle master connection")?;
    }

    Ok(())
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

async fn handle(
    mut stream: TcpStream,
    mut sender: Sender<Command>,
    state: std::sync::Arc<crate::server::ServerState>,
) -> anyhow::Result<()> {
    let addr = stream.peer_addr().context("Get connection address")?;
    let (reader, mut writer) = stream.split();
    let mut transaction = false;
    let mut commands = Vec::new();
    let mut subscribed = Subscriptions::new();
    let mut framed = FramedRead::new(reader, CommandDecoder);

    loop {
        let (com, raw_bytes) = tokio::select! {
            item = framed.next() => match item {
                Some(Ok(item)) => item,
                _ => break,
            },
            Some((name, message)) = subscribed.next(), if !subscribed.is_empty() => {
                if let Ok(message) = message {
                    writer
                        .write_all(
                            to_string(&("message", name.as_str(), message.as_str()))
                                .context("Serialize message")?
                                .as_bytes(),
                        )
                        .await
                        .context("Send published message")?;
                    writer.flush().await.context("Flush published message")?;
                }
                continue;
            }
        };

        if com.is_write() || matches!(com, ParseCommand::ReplConf(command::ReplConf::GetAck)) {
            let n = raw_bytes.len();
            let _ = state.write_tx.send(raw_bytes).context("Send write command");
            state
                .repl_offset
                .fetch_add(n, std::sync::atomic::Ordering::Release);
        }

        if matches!(com, ParseCommand::Psync { .. }) {
            writer
                .write_all(format!("+FULLRESYNC {RESP_ID} 0\r\n").as_bytes())
                .await
                .context("Send PSYNC response")?;

            writer
                .write_all(format!("${}\r\n", EMPTY_RDB.len()).as_bytes())
                .await
                .context("Write header")?;

            writer.write_all(EMPTY_RDB).await.context("Write RDB")?;
            writer.flush().await.context("Flush RDB to master")?;

            let mut rx = state.write_tx.subscribe();
            state.replica_acks.lock().unwrap().insert(addr, 0);

            loop {
                tokio::select! {
                    Ok(cmd) = rx.recv() => {
                        writer.write_all(cmd.as_bytes()).await?;
                        writer.flush().await.context("Flush command to master")?;
                    }
                    Some(Ok((com, _))) = framed.next() => {
                        if let ParseCommand::ReplConf(crate::command::ReplConf::Ack(offset)) = com {
                            state.replica_acks.lock().unwrap().insert(addr, offset);
                            state.wait_notify.notify_waiters();
                        }
                    }
                }
            }
        } else if matches!(com, ParseCommand::Multi) {
            transaction = true;
            writer
                .write_all("+OK\r\n".as_bytes())
                .await
                .context("Send OK response")?;
            writer
                .flush()
                .await
                .context("Flush OK response to master")?;
        } else if matches!(com, ParseCommand::Exec) {
            if transaction {
                transaction = false;
                writer
                    .write_all(format!("*{}\r\n", commands.len()).as_bytes())
                    .await
                    .context("Send EXEC array header")?;

                for cmd in commands.drain(..) {
                    crate::command::handler::handle_request(
                        cmd,
                        &mut sender,
                        &mut writer,
                        addr,
                        &state,
                    )
                    .await?;
                }
            } else {
                writer
                    .write_all("-ERR EXEC without MULTI\r\n".as_bytes())
                    .await
                    .context("Send OK response")?;
                writer
                    .flush()
                    .await
                    .context("Flush EXEC response to master")?;
            }
        } else if matches!(com, ParseCommand::Discard) {
            if transaction {
                transaction = false;
                writer
                    .write_all("+OK\r\n".as_bytes())
                    .await
                    .context("Send OK response")?;
                writer.flush().await?;
            } else {
                writer
                    .write_all("-ERR DISCARD without MULTI\r\n".as_bytes())
                    .await
                    .context("Send OK response")?;
                writer.flush().await?;
            }
        } else if let ParseCommand::Subscribe { name } = &com {
            // TODO: transaction
            channel::subscribe(&state, name.clone(), &mut subscribed).await?;
            writer
                .write_all(
                    to_string(&("subscribe", name.as_str(), subscribed.len()))
                        .context("Serialize SUBSCRIBE response")?
                        .as_bytes(),
                )
                .await
                .context("Send SUBSCRIBE response")?;
            writer.flush().await.context("Flush SUBSCRIBE response")?;
        } else if !subscribed.is_empty() {
            channel::handle_subscribed(com, &mut subscribed, &mut writer).await?;
        } else if transaction {
            commands.push(com);
            writer
                .write_all("+QUEUED\r\n".as_bytes())
                .await
                .context("Send response")?;
            writer.flush().await?;
        } else {
            crate::command::handler::handle_request(com, &mut sender, &mut writer, addr, &state)
                .await?;
        }
    }

    Ok(())
}

async fn handle_replica(
    reader: BufReader<TcpStream>,
    mut sender: Sender<Command>,
    state: std::sync::Arc<crate::server::ServerState>,
) -> anyhow::Result<()> {
    let buffer = reader.buffer().to_vec();
    let inner = reader.into_inner();
    let addr = inner.peer_addr().context("get peer addr")?;
    let (inner_reader, mut inner_writer) = inner.into_split();

    // `FramedRead` reads from the socket before it tries to decode, so bytes already
    // buffered (e.g. a command sent right after the RDB) would never be decoded.
    // Chain them in front of the socket so they are read first.
    let chained = tokio::io::AsyncReadExt::chain(std::io::Cursor::new(buffer), inner_reader);
    let mut framed = FramedRead::new(chained, CommandDecoder);

    let mut offset = 0;

    while let Some(Ok((com, raw_bytes))) = framed.next().await {
        if matches!(
            com,
            ParseCommand::ReplConf(crate::command::ReplConf::GetAck)
        ) {
            inner_writer
                .write_all(
                    to_string(&["REPLCONF", "ACK", &format!("{offset}")])
                        .context("Serialize ack command")?
                        .as_bytes(),
                )
                .await
                .context("Send ACK response")?;
            inner_writer.flush().await.context("Flush ACK response")?;
        }

        if com.is_write() {
            let _ =
                crate::command::handler::process_request(com, &mut sender, addr, &state).await?;
        }

        offset += raw_bytes.len();
    }
    Ok(())
}
