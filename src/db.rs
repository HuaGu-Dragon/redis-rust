use std::time::Instant;

pub struct DbValue {
    pub value: String,
    pub expiry: Option<Instant>,
}
