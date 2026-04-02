use anyhow::Context;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
};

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
    stream.write_all(b"+PONG\r\n").await.context("Send PONG")
}
