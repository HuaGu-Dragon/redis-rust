use serde::Deserialize;
use tokio::sync::oneshot::Sender;

#[derive(Deserialize, PartialEq, Debug)]
#[serde(untagged)]
pub enum Ty<'a> {
    #[serde(borrow)]
    String(&'a str),
    Array(Vec<Ty<'a>>),
}

pub enum Command {
    Get {
        arg: String,
        sender: Sender<anyhow::Result<String>>,
    },
    Set {
        k: String,
        v: String,
        field: Option<SetField>,
        sender: Sender<anyhow::Result<()>>,
    },
    RPush {
        k: String,
        v: String,
        sender: Sender<anyhow::Result<u64>>,
    },
}

pub enum SetField {
    EX(usize),
    PX(usize),
}
