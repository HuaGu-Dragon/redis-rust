use anyhow::Context;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::command::Ty;

mod command;
mod resp;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379")
        .await
        .context("Bind listener")?;

    loop {
        let (socket, _) = listener.accept().await.context("Accept connection")?;

        tokio::spawn(ping_ping(socket));
    }
}

async fn ping_ping(mut stream: TcpStream) -> anyhow::Result<()> {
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
                [Ty::String(com), Ty::String(txt)] => match com.as_bytes() {
                    b"ECHO" => stream
                        .write_all(format!("${}\r\n{}\r\n", txt.len(), txt).as_bytes())
                        .await
                        .context("Send echo")?,
                    _ => todo!(),
                },
                _ => todo!(),
            },
        }
    }
}
