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

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    ms: u64,
    seq: u64,
}

impl StreamId {
    pub fn new(ms: u64, seq: u64) -> Self {
        Self { ms, seq }
    }

    pub fn ms(&self) -> u64 {
        self.ms
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }
}

pub type StreamEntry = Vec<(String, String)>;

#[derive(Debug, Clone)]
pub struct Stream {
    entries: BTreeMap<StreamId, StreamEntry>,

    last_id: StreamId,
}

impl Stream {
    pub fn first(id: StreamId, entry: StreamEntry) -> Result<Self, &'static str> {
        let last_id = StreamId::default();

        if id <= last_id {
            return Err("ERR The ID specified in XADD must be greater than 0-0");
        }

        let entries = BTreeMap::from([(id, entry)]);

        Ok(Self {
            entries,
            last_id: id,
        })
    }

    pub fn insert(&mut self, id: StreamId, entry: StreamEntry) -> Result<StreamId, &'static str> {
        if id <= self.last_id {
            return Err(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
            );
        }

        self.entries.insert(id, entry);
        self.last_id = id;

        Ok(id)
    }
}

pub struct DbValue {
    pub data: DataType,
    pub expiry: Option<Instant>,
}

#[test]
fn test_stream_insert() {
    let mut stream = Stream::first(
        StreamId { ms: 1, seq: 1 },
        vec![("strawberry".to_string(), "blueberry".to_string())],
    )
    .unwrap();

    stream
        .insert(
            StreamId { ms: 1, seq: 2 },
            vec![("apple".to_string(), "pineapple".to_string())],
        )
        .unwrap();

    assert!(
        stream
            .insert(
                StreamId { ms: 1, seq: 2 },
                vec![("banana".to_string(), "orange".to_string())],
            )
            .is_err()
    );
}
