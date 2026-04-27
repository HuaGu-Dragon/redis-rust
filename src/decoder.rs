use bytes::Buf;
use tokio_util::codec::Decoder;

use crate::{
    WRITE_COMMANDS_TX,
    command::{ParseCommand, Ty},
    is_write_command,
    resp::{self, error::Error},
};

#[derive(Default)]
pub struct CommandDecoder {
    bytes: usize,
    current: usize,
}

impl CommandDecoder {
    pub fn offset(&self) -> usize {
        self.bytes - self.current
    }
}

const MAX: usize = 1024;

impl Decoder for CommandDecoder {
    type Item = ParseCommand;

    type Error = anyhow::Error;

    fn decode(&mut self, src: &mut bytes::BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.is_empty() {
            return Ok(None);
        }

        if src.len() > MAX {
            anyhow::bail!("Request too large")
        }

        let Ok(buf) = std::str::from_utf8(src) else {
            return Ok(None);
        };

        match resp::de::from_str::<Ty>(buf) {
            Ok((ty, consumed)) => {
                let command = ty.try_into()?;

                // TODO: this should not in decoder, need to refactor
                if is_write_command(&command)
                    || matches!(
                        command,
                        ParseCommand::ReplConf(crate::command::ReplConf::GetAck)
                    )
                {
                    let _ = WRITE_COMMANDS_TX.send(buf[..consumed].to_string());
                }

                src.advance(consumed);
                self.bytes += consumed;
                self.current = consumed;
                Ok(Some(command))
            }
            Err(Error::Eof | Error::Syntax) => anyhow::bail!(""),
            Err(_) => Ok(None),
        }
    }
}
