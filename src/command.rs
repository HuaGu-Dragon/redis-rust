use serde::Deserialize;

#[derive(Deserialize, PartialEq, Debug)]
#[serde(untagged)]
pub enum Ty<'a> {
    #[serde(borrow)]
    String(&'a str),
    Array(Vec<Ty<'a>>),
}

pub enum Command {
    GET {
        arg: String,
        sender: tokio::sync::oneshot::Sender<anyhow::Result<String>>,
    },
    SET {
        k: String,
        v: String,
        sender: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
}
