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
    ms: usize,
    seq: usize,
}

impl StreamId {
    pub fn new(ms: usize, seq: Option<usize>, last_id: Self) -> Result<Self, &'static str> {
        let seq = seq.unwrap_or_else(|| {
            if ms == last_id.ms {
                last_id.seq + 1
            } else if ms == 0 {
                1
            } else {
                0
            }
        });

        if ms == 0 && seq == 0 {
            return Err("ERR The ID specified in XADD must be greater than 0-0");
        }

        if ms < last_id.ms {
            return Err(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
            );
        }

        if ms == last_id.ms && seq <= last_id.seq {
            return Err(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
            );
        }

        Ok(Self { ms, seq })
    }

    // TODO: simpify the logic
    fn from_parts(ms: usize, seq: Option<usize>) -> Self {
        let seq = seq.unwrap_or(usize::MAX);
        Self { ms, seq }
    }

    pub fn ms(&self) -> usize {
        self.ms
    }

    pub fn seq(&self) -> usize {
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
    pub fn first(ms: usize, seq: Option<usize>, entry: StreamEntry) -> Result<Self, &'static str> {
        let id = StreamId::new(ms, seq, StreamId::default())?;

        let entries = BTreeMap::from([(id, entry)]);

        Ok(Self {
            entries,
            last_id: id,
        })
    }

    pub fn insert(
        &mut self,
        ms: usize,
        seq: Option<usize>,
        entry: StreamEntry,
    ) -> Result<StreamId, &'static str> {
        let id = StreamId::new(ms, seq, self.last_id)?;

        self.entries.insert(id, entry);
        self.last_id = id;

        Ok(id)
    }

    pub fn query(
        &self,
        start_ms: usize,
        start_seq: Option<usize>,
        end_ms: usize,
        end_seq: Option<usize>,
    ) -> Result<Vec<(String, Vec<String>)>, &'static str> {
        let start = StreamId::from_parts(start_ms, start_seq);
        let end = StreamId::from_parts(end_ms, end_seq);

        Ok(self
            .entries
            .range(start..=end)
            .map(|(id, entry)| {
                (
                    format!("{}-{}", id.ms, id.seq),
                    entry.iter().flat_map(|(k, v)| [k, v]).cloned().collect(),
                )
            })
            .collect())
    }

    pub fn last_id(&self) -> StreamId {
        self.last_id
    }
}

pub struct DbValue {
    pub data: DataType,
    pub expiry: Option<Instant>,
}

#[test]
fn test_stream_insert() {
    let mut stream = Stream::first(
        1,
        Some(1),
        vec![("strawberry".to_string(), "blueberry".to_string())],
    )
    .unwrap();

    stream
        .insert(
            1,
            Some(2),
            vec![("apple".to_string(), "pineapple".to_string())],
        )
        .unwrap();

    assert!(
        stream
            .insert(
                1,
                Some(2),
                vec![("banana".to_string(), "orange".to_string())],
            )
            .is_err()
    );
}

#[test]
fn test_stream_query() {
    let mut stream =
        Stream::first(0, Some(1), vec![("pear".to_string(), "mango".to_string())]).unwrap();

    stream
        .insert(
            0,
            Some(2),
            vec![("banana".to_string(), "pineapple".to_string())],
        )
        .unwrap();

    stream
        .insert(
            0,
            Some(3),
            vec![("banana".to_string(), "raspberry".to_string())],
        )
        .unwrap();

    let expected = vec![
        (
            "0-2".to_string(),
            vec!["banana".to_string(), "pineapple".to_string()],
        ),
        (
            "0-3".to_string(),
            vec!["banana".to_string(), "raspberry".to_string()],
        ),
    ];

    assert_eq!(expected, stream.query(0, Some(2), 0, Some(4)).unwrap());
}
