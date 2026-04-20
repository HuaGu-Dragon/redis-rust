use std::{borrow::Cow, fmt::Display};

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

impl Display for Ty<'_> {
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

pub enum ParseCommand {
    Get {
        k: String,
    },
    Set {
        k: String,
        v: String,
        field: Option<SetField>,
    },
    LPush {
        k: String,
        v: Vec<String>,
    },
    RPush {
        k: String,
        v: Vec<String>,
    },
    LRange {
        k: String,
        start: isize,
        end: isize,
    },
    LPop {
        k: String,
    },
    LPopMultiple {
        k: String,
        n: usize,
    },
    LLen {
        k: String,
    },
    Blpop {
        k: String,
    },
    Type {
        k: String,
    },
    Xadd {
        k: String,
        ms: usize,
        seq: Option<usize>,
        fields: Vec<(String, String)>,
    },
    Xrange {
        k: String,
        start_ms: usize,
        start_seq: usize,
        end_ms: usize,
        end_seq: usize,
    },
    Xread {
        block: bool,
        k: Vec<String>,
        ids: Vec<Option<(usize, usize)>>,
    },
    Incr {
        k: String,
    },
}

pub struct Command {
    pub inner: ParseCommand,
    pub sender: Sender<Cow<'static, str>>,
}

impl Command {
    pub fn new(inner: ParseCommand, sender: Sender<Cow<'static, str>>) -> Self {
        Self { inner, sender }
    }
}

pub enum SetField {
    EX(usize),
    PX(usize),
}
