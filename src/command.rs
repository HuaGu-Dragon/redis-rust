use std::fmt::Display;

use serde::Deserialize;
use tokio::sync::oneshot::Sender;

#[derive(Deserialize, PartialEq, Debug)]
#[serde(untagged)]
pub enum Ty<'a> {
    #[serde(borrow)]
    String(&'a str),
    #[serde(borrow)]
    Array(Vec<&'a str>),
}

impl<'a> Display for Ty<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ty::String(s) => write!(f, "{s}"),
            Ty::Array(items) => {
                let mut iter = items.iter();
                write!(f, "[")?;
                if let Some(first) = iter.next() {
                    write!(f, "{first}")?;
                    for item in iter {
                        write!(f, ",")?;
                        write!(f, "{}", item)?;
                    }
                }
                write!(f, "]")
            }
        }
    }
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
    LPush {
        k: String,
        v: Vec<String>,
        sender: Sender<anyhow::Result<usize>>,
    },
    RPush {
        k: String,
        v: Vec<String>,
        sender: Sender<anyhow::Result<usize>>,
    },
    LRange {
        k: String,
        start: isize,
        end: isize,
        sender: Sender<anyhow::Result<Vec<String>>>,
    },
    LPop {
        k: String,
        sender: Sender<anyhow::Result<String>>,
    },
    LPopMultiple {
        k: String,
        n: usize,
        sender: Sender<anyhow::Result<Vec<String>>>,
    },
    LLen {
        k: String,
        sender: Sender<anyhow::Result<usize>>,
    },
    Blpop {
        k: String,
        sender: Sender<anyhow::Result<Vec<String>>>,
    },
    Type {
        k: String,
        sender: Sender<&'static str>,
    },
    XADD {
        k: String,
        ms: u64,
        seq: Option<u64>,
        fields: Vec<(String, String)>,
        sender: Sender<Result<String, &'static str>>,
    },
}

pub enum SetField {
    EX(usize),
    PX(usize),
}
