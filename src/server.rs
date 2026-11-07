use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Mutex, atomic::AtomicUsize},
};
use tokio::sync::{broadcast, mpsc};

use crate::channel::PubSub;

pub struct ServerState {
    pub write_tx: broadcast::Sender<String>,
    pub repl_offset: AtomicUsize,
    pub replica_acks: Mutex<HashMap<SocketAddr, usize>>,
    pub wait_notify: tokio::sync::Notify,
    pub pubsub: mpsc::Sender<PubSub>,
}

impl Default for ServerState {
    fn default() -> Self {
        Self::new()
    }
}

impl ServerState {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(100);
        Self {
            write_tx: tx,
            repl_offset: AtomicUsize::new(0),
            replica_acks: Mutex::default(),
            wait_notify: tokio::sync::Notify::new(),
            pubsub: crate::channel::spawn(),
        }
    }
}
