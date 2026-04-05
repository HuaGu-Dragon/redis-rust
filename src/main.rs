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
                Command::RPush { k, v, sender } => match cache.entry(k) {
                    Entry::Occupied(mut occupied_entry) => match occupied_entry.get_mut().data {
                        DataType::String(_) => todo!(),
                        DataType::List(ref mut array) => {
                            array.push_back(v);
                            sender
                                .send(Ok(array.len() as u64))
                                .expect("the receiver drop");
                        }
                    },
                    Entry::Vacant(vacant_entry) => {
                        let mut array = VecDeque::with_capacity(4);
                        array.push_back(v);
                        vacant_entry.insert(DbValue {
                            data: DataType::List(array),
                            expiry: None,
                        });

                        // NOTE: we can return 1 here because the element was successfully pushed
                        sender.send(Ok(1)).expect("the receiver drop");
                    }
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
            Ty::String(s) => match s.to_uppercase().as_bytes() {
                b"PING" => stream.write_all(b"+PONG\r\n").await.context("Send PONG")?,
                _ => todo!(),
            },
            Ty::Array(items) => match items.as_slice() {
                [Ty::String(com)] => match com.to_uppercase().as_bytes() {
                    b"PING" => stream.write_all(b"+PONG\r\n").await.context("Send PONG")?,
                    _ => todo!(),
                },
                [Ty::String(com), Ty::String(arg1)] => match com.to_uppercase().as_bytes() {
                    b"ECHO" => stream
                        .write_all(format!("${}\r\n{}\r\n", arg1.len(), arg1).as_bytes())
                        .await
                        .context("Send echo")?,
                    b"GET" => {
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
                                .write_all(format!("${}\r\n{}\r\n", s.len(), s).as_bytes())
                                .await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send Get result")?;
                    }
                    _ => todo!(),
                },
                [Ty::String(com), Ty::String(arg1), Ty::String(arg2)] => {
                    match com.to_uppercase().as_bytes() {
                        b"SET" => {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            sender
                                .send(Command::Set {
                                    k: arg1.to_string(),
                                    v: arg2.to_string(),
                                    field: None,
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
                        b"RPUSH" => {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            sender
                                .send(Command::RPush {
                                    k: arg1.to_string(),
                                    v: arg2.to_string(),
                                    sender: tx,
                                })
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
                        _ => todo!(),
                    }
                }
                [
                    Ty::String(com),
                    Ty::String(arg1),
                    Ty::String(arg2),
                    Ty::String(arg3),
                    Ty::String(time),
                ] => match com.to_uppercase().as_bytes() {
                    b"SET" => {
                        let (tx, rx) = tokio::sync::oneshot::channel();

                        let field = match arg3.to_uppercase().as_bytes() {
                            b"EX" => Some(SetField::EX(time.parse().context("parse EX time")?)),
                            b"PX" => Some(SetField::PX(time.parse().context("parse PX time")?)),
                            _ => None,
                        };

                        sender
                            .send(Command::Set {
                                k: arg1.to_string(),
                                v: arg2.to_string(),
                                field,
                                sender: tx,
                            })
                            .await
                            .context("Send GET request")?;

                        let result = rx.await.context("Receive SET result")?;

                        if result.is_ok() {
                            stream.write_all("+OK\r\n".as_bytes()).await
                        } else {
                            stream.write_all("$-1\r\n".as_bytes()).await
                        }
                        .context("Send Get result")?;
                    }
                    _ => todo!(),
                },
                _ => todo!(),
            },
        }
    }
}
