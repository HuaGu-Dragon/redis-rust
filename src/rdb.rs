use std::{
    collections::HashMap,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use tokio::io::{AsyncReadExt, BufReader};

pub struct Rdb {
    pub metadata: HashMap<String, String>,
    pub data: HashMap<String, RdbEntry>,
}

pub struct RdbEntry {
    pub value: String,
    pub expiry: Option<SystemTime>,
}

pub enum ParseState {
    Metadata,
    Database,
    Done,
}

enum Length {
    Len(usize),
    /// Integer stored as a string (special encoding), already converted.
    Int(String),
}

impl Rdb {
    pub async fn new(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let file = tokio::fs::File::open(path).await.context("open rdb file")?;
        let mut file = BufReader::new(file);

        let mut magic = [0; 5];
        file.read_exact(&mut magic).await.context("parse magic")?;
        anyhow::ensure!(&magic == b"REDIS", "invalid rdb magic");

        let mut ver = [0; 4];
        file.read_exact(&mut ver).await.context("parse version")?;
        anyhow::ensure!(ver.iter().all(u8::is_ascii_digit), "invalid rdb version");

        let mut state = ParseState::Metadata;
        let mut metadata = HashMap::new();
        let mut data = HashMap::new();

        loop {
            match state {
                ParseState::Metadata => {
                    let op_code = file.read_u8().await.context("read op_code")?;

                    match op_code {
                        0xFA => {
                            let key = Self::parse_string(&mut file).await.context("parse key")?;
                            let value =
                                Self::parse_string(&mut file).await.context("parse value")?;

                            metadata.insert(key, value);
                        }
                        0xFE => state = ParseState::Database,
                        0xFF => state = ParseState::Done,
                        other => anyhow::bail!("unexpected metadata op code {other:#x}"),
                    }
                }
                ParseState::Database => {
                    // Database index; all databases are merged into one.
                    let _ = Self::parse_length(&mut file)
                        .await
                        .context("read db index")?;

                    let mut expiry: Option<SystemTime> = None;

                    loop {
                        let op_code = file.read_u8().await.context("read db op_code")?;

                        match op_code {
                            0xFB => {
                                let _ = Self::parse_length(&mut file)
                                    .await
                                    .context("read hash table size")?;
                                let _ = Self::parse_length(&mut file)
                                    .await
                                    .context("read expire table size")?;
                            }
                            0xFC => {
                                let ms = file.read_u64_le().await.context("read expiry ms")?;
                                expiry = Some(UNIX_EPOCH + Duration::from_millis(ms));
                            }
                            0xFD => {
                                let secs = file.read_u32_le().await.context("read expiry secs")?;
                                expiry = Some(UNIX_EPOCH + Duration::from_secs(secs as u64));
                            }
                            // Value type 0 = string
                            0x00 => {
                                let key =
                                    Self::parse_string(&mut file).await.context("parse key")?;
                                let value =
                                    Self::parse_string(&mut file).await.context("parse value")?;

                                data.insert(
                                    key,
                                    RdbEntry {
                                        value,
                                        expiry: expiry.take(),
                                    },
                                );
                            }
                            // Start of another database section
                            0xFE => break,
                            0xFF => {
                                state = ParseState::Done;
                                break;
                            }
                            other => anyhow::bail!("unsupported db op code {other:#x}"),
                        }
                    }
                }
                ParseState::Done => break,
            }
        }

        Ok(Self { metadata, data })
    }

    async fn parse_length<R>(bytes: &mut R) -> anyhow::Result<Length>
    where
        R: AsyncReadExt + Unpin,
    {
        let first = bytes.read_u8().await.context("read length byte")?;

        Ok(match first >> 6 {
            0b00 => Length::Len((first & 0x3F) as usize),
            0b01 => {
                let second = bytes.read_u8().await.context("read length byte")?;
                Length::Len((((first & 0x3F) as usize) << 8) | second as usize)
            }
            0b10 => Length::Len(bytes.read_u32().await.context("read u32 length")? as usize),
            _ => match first & 0x3F {
                0 => Length::Int(bytes.read_i8().await.context("read i8")?.to_string()),
                1 => Length::Int(bytes.read_i16_le().await.context("read i16")?.to_string()),
                2 => Length::Int(bytes.read_i32_le().await.context("read i32")?.to_string()),
                other => anyhow::bail!("unsupported special encoding {other:#x}"),
            },
        })
    }

    async fn parse_string<R>(bytes: &mut R) -> anyhow::Result<String>
    where
        R: AsyncReadExt + Unpin,
    {
        let length = match Self::parse_length(bytes).await? {
            Length::Len(len) => len,
            Length::Int(s) => return Ok(s),
        };

        let mut buf = vec![0; length];

        bytes
            .read_exact(&mut buf)
            .await
            .context("Reading string bytes")?;

        String::from_utf8(buf).context("Converting the bytes into a string")
    }
}
