use serde::Deserialize;

#[derive(Deserialize, PartialEq, Debug)]
#[serde(untagged)]
pub enum Ty<'a> {
    #[serde(borrow)]
    String(&'a str),
    PositiveInteger(usize),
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
        field: Option<SetField>,
        sender: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
}

pub enum SetField {
    EX(usize),
    PX(usize),
}
