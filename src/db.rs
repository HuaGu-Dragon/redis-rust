use std::{
    collections::{BTreeMap, VecDeque},
    time::Instant,
};

#[derive(Debug, Clone)]
pub enum DataType {
    String(String),
    List(VecDeque<String>),
    Stream(Stream),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    ms: u64,
    seq: u64,
}

pub type StreamEntry = Vec<(String, String)>;

#[derive(Debug, Clone)]
pub struct Stream {
    entries: BTreeMap<String, StreamEntry>,
}

impl Stream {
    pub fn new(entries: BTreeMap<String, StreamEntry>) -> Self {
        Self { entries }
    }
}

pub struct DbValue {
    pub data: DataType,
    pub expiry: Option<Instant>,
}
