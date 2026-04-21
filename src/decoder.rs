use bytes::Buf;
use tokio_util::codec::Decoder;

use crate::{
    command::{ParseCommand, Ty},
    resp::{self, error::Error},
};

pub struct CommandDecoder;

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
            Ok(ty) => {
                let command = ty.try_into()?;
                src.advance(buf.len());
                Ok(Some(command))
            }
            Err(Error::Eof | Error::Syntax) => anyhow::bail!(""),
            Err(_) => Ok(None),
        }
    }
}
