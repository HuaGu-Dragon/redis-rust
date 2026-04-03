use std::{
    collections::HashMap,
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
    db::DbValue,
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
                Command::GET { arg, sender } => match cache.get(&arg) {
                    Some(s) => {
                        if let Some(expiry) = &s.expiry
                            && expiry <= &Instant::now()
                        {
                            cache.remove(&arg);
                            sender.send(Err(anyhow!(""))).expect("the receiver drop");
                        } else {
                            sender.send(Ok(s.value.clone())).expect("the receiver drop");
                        }
                    }
                    None => sender.send(Err(anyhow!(""))).expect("the receiver drop"),
                },
                Command::SET {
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

                    cache.insert(k, DbValue { value: v, expiry });
                    sender.send(Ok(())).expect("the receiver drop");
                }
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
                            .send(Command::GET {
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
                                .send(Command::SET {
                                    k: arg1.to_string(),
                                    v: arg2.to_string(),
                                    field: None,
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
                    }
                }
                [
                    Ty::String(com),
                    Ty::String(arg1),
                    Ty::String(arg2),
                    Ty::String(arg3),
                    Ty::String(time),
                ] => {
                    match com.to_uppercase().as_bytes() {
                        b"SET" => {
                            let (tx, rx) = tokio::sync::oneshot::channel();

                            let field = match arg3.to_uppercase().as_bytes() {
                                b"EX" => Some(SetField::EX(time.parse().context("parse EX time")?)),
                                b"PX" => Some(SetField::PX(time.parse().context("parse PX time")?)),
                                _ => None,
                            };

                            sender
                                .send(Command::SET {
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
                    }
                    todo!()
                }
                _ => todo!(),
            },
            _ => todo!(),
        }
    }
}
