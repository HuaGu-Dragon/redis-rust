use std::{collections::VecDeque, time::Instant};

#[derive(Debug, Clone)]
pub enum DataType {
    String(String),
    List(VecDeque<String>),
}

pub struct DbValue {
    pub data: DataType,
    pub expiry: Option<Instant>,
}
