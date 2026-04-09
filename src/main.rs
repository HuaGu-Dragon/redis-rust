use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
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
    db::{DataType, DbValue},
    resp::ser::to_string,
};

mod command;
mod db;
mod resp;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379")
        .await
        .context("Bind listener")?;

    let (tx, mut rx) = tokio::sync::mpsc::channel(1024);

    tokio::spawn(async move {
        let mut cache: HashMap<String, DbValue> = HashMap::new();
        while let Some(ty) = rx.recv().await {
            match ty {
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
                                db::DataType::List(_) => todo!(),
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
                Command::LPush { k, v, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::String(_) => todo!(),
                        DataType::List(ref mut array) => {
                            array.reserve(v.len());

                            for item in v {
                                array.push_front(item);
                            }

                            sender.send(Ok(array.len())).expect("the receiver drop");
                        }
                    },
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
                },
                Command::RPush { k, v, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::String(_) => todo!(),
                        DataType::List(ref mut array) => {
                            array.extend(v);
                            sender.send(Ok(array.len())).expect("the receiver drop");
                        }
                    },
                    Entry::Vacant(vacant_entry) => {
                        let array = VecDeque::from(v);

                        sender.send(Ok(array.len())).expect("the receiver drop");

                        vacant_entry.insert(DbValue {
                            data: DataType::List(array),
                            expiry: None,
                        });
                    }
                },
                Command::LRange {
                    k,
                    start,
                    end,
                    sender,
                } => match cache.get(&k) {
                    Some(v) => match v.data {
                        DataType::String(_) => todo!(),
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
                    },
                    None => sender.send(Ok(vec![])).expect("the receiver drop"),
                },
                Command::LPop { k, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::String(_) => todo!(),
                        DataType::List(ref mut items) => {
                            let item = items.pop_front();
                            if let Some(s) = item {
                                sender.send(Ok(s))
                            } else {
                                sender.send(Err(anyhow!("")))
                            }
                            .expect("the receiver drop")
                        }
                    },
                    Entry::Vacant(_) => sender.send(Err(anyhow!(""))).expect("the receiver drop"),
                },
                Command::LPopMultiple { k, n, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::String(_) => todo!(),
                        DataType::List(ref mut items) => {
                            let poped = n.min(items.len()).max(0);

                            let items = items.drain(..poped).collect();
                            sender.send(Ok(items)).expect("the receiver drop");
                        }
                    },
                    Entry::Vacant(_) => sender.send(Err(anyhow!(""))).expect("the receiver drop"),
                },
                Command::LLen { k, sender } => match cache.get(&k) {
                    Some(v) => match v.data {
                        DataType::String(_) => todo!(),
                        DataType::List(ref items) => {
                            sender.send(Ok(items.len())).expect("the receiver drop");
                        }
                    },
                    None => sender.send(Ok(0)).expect("the receiver drop"),
                },
            };
        }
    });

    loop {
        let (socket, _) = listener.accept().await.context("Accept connection")?;

        tokio::spawn(handle(socket, tx.clone()));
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
                            .context("Send LPop request")?;

                        let result = rx.await.context("Receive LPop result")?;

                        if let Ok(s) = result {
                            stream
                                .write_all(
                                    to_string(&s).context("Serialize LPop result")?.as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send LPop result")?;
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
                            .context("Send LPop request")?;

                        let result = rx.await.context("Receive LPop result")?;

                        if let Ok(s) = result {
                            stream
                                .write_all(
                                    to_string(&s).context("Serialize LPop result")?.as_bytes(),
                                )
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send LPop result")?;
                    }
                    _ => todo!(),
                },
                _ => todo!(),
            },
        }
    }
}
