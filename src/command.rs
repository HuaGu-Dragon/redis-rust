use std::{borrow::Cow, fmt::Display, net::SocketAddr};

use serde::Deserialize;
use tokio::sync::oneshot::Sender;

pub mod handler;
mod parse;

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

#[derive(Debug)]
pub enum ReplConf {
    Port(u16),
    Capa(&'static str),
    GetAck,
    Ack(usize),
}

#[derive(Debug)]
pub enum ConfigArg {
    Get(String),
}

#[derive(Debug)]
pub enum ParseCommand {
    Ping,
    Multi,
    Exec,
    Discard,
    ReplConf(ReplConf),
    Psync {
        id: String,
        offset: String,
    },
    Wait {
        num: usize,
        timeout: u64,
    },
    Config(ConfigArg),
    Keys {
        k: String,
    },
    Echo {
        k: String,
    },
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
        timeout: f64,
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
        timeout: Option<u64>,
        k: Vec<String>,
        ids: Vec<Option<(usize, usize)>>,
    },
    Incr {
        k: String,
    },
    Info {
        k: String,
    },
    Subscribe {
        name: String,
    },
    UnSubscribe {
        name: String,
    },
    Publish {
        name: String,
        message: String,
    },
    ZADD {
        k: String,
        score: f64,
        member: String,
    },
}

pub struct Command {
    pub inner: ParseCommand,
    pub addr: SocketAddr,
    pub sender: Sender<Cow<'static, str>>,
}

impl Command {
    pub fn new(inner: ParseCommand, addr: SocketAddr, sender: Sender<Cow<'static, str>>) -> Self {
        Self {
            inner,
            addr,
            sender,
        }
    }
}

impl TryFrom<Ty<'_>> for ParseCommand {
    type Error = anyhow::Error;

    fn try_from(value: Ty<'_>) -> Result<Self, Self::Error> {
        match value {
            Ty::String(s) => match s {
                "PING" => Ok(ParseCommand::Ping),
                _ => anyhow::bail!("Unexpected command: {s}"),
            },
            Ty::Array(items) => match items.as_slice() {
                [com] => match com {
                    ping if ping.eq_ignore_ascii_case("PING") => Ok(ParseCommand::Ping),
                    multi if multi.eq_ignore_ascii_case("MULTI") => Ok(ParseCommand::Multi),
                    exec if exec.eq_ignore_ascii_case("EXEC") => Ok(ParseCommand::Exec),
                    discard if discard.eq_ignore_ascii_case("DISCARD") => Ok(ParseCommand::Discard),
                    _ => anyhow::bail!("Unexpected command: {com}"),
                },
                [com, k] => match com {
                    echo if echo.eq_ignore_ascii_case("ECHO") => parse::parse_echo(k),
                    get if get.eq_ignore_ascii_case("GET") => parse::parse_get(k),
                    lpop if lpop.eq_ignore_ascii_case("LPOP") => parse::parse_lpop(k),
                    llen if llen.eq_ignore_ascii_case("LLEN") => parse::parse_llen(k),
                    ty if ty.eq_ignore_ascii_case("TYPE") => parse::parse_ty(k),
                    incr if incr.eq_ignore_ascii_case("INCR") => parse::parse_incr(k),
                    info if info.eq_ignore_ascii_case("INFO") => parse::parse_info(k),
                    keys if keys.eq_ignore_ascii_case("KEYS") => parse::parse_keys(k),
                    sub if sub.eq_ignore_ascii_case("SUBSCRIBE") => parse::parse_subscribe(k),
                    uns if uns.eq_ignore_ascii_case("UNSUBSCRIBE") => parse::parse_unsubscribe(k),
                    _ => anyhow::bail!("Unexpected command: {com} with {k}"),
                },
                [com, args @ ..] => match com {
                    conf if conf.eq_ignore_ascii_case("REPLCONF") => parse::parse_conf(args),
                    config if config.eq_ignore_ascii_case("CONFIG") => parse::parse_config(args),
                    wait if wait.eq_ignore_ascii_case("WAIT") => parse::parse_wait(args),
                    psync if psync.eq_ignore_ascii_case("PSYNC") => parse::parse_psync(args),
                    set if set.eq_ignore_ascii_case("SET") => parse::parse_set(args),
                    lpush if lpush.eq_ignore_ascii_case("LPUSH") => parse::parse_lpush(args),
                    rpush if rpush.eq_ignore_ascii_case("RPUSH") => parse::parse_rpush(args),
                    lrange if lrange.eq_ignore_ascii_case("LRANGE") => parse::parse_lrange(args),
                    lpop if lpop.eq_ignore_ascii_case("LPOP") => parse::parse_lpush_muti(args),
                    blpop if blpop.eq_ignore_ascii_case("BLPOP") => parse::parse_blpop(args),
                    xadd if xadd.eq_ignore_ascii_case("XADD") => parse::parse_xadd(args),
                    xrange if xrange.eq_ignore_ascii_case("XRANGE") => parse::parse_xrange(args),
                    xread if xread.eq_ignore_ascii_case("XREAD") => parse::parse_xread(args),
                    r#pub if r#pub.eq_ignore_ascii_case("PUBLISH") => parse::parse_publish(args),
                    zadd if zadd.eq_ignore_ascii_case("ZADD") => parse::parse_zadd(args),
                    _ => anyhow::bail!("Unexpected command: {com} with {args:?}"),
                },

                err => anyhow::bail!("Unexpected input array: {err:?}"),
            },
        }
    }
}

#[derive(Debug)]
pub enum SetField {
    EX(usize),
    PX(usize),
}

/// Lowercase command name, as Redis prints it in error messages.
impl Display for ParseCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            ParseCommand::Ping => "ping",
            ParseCommand::Multi => "multi",
            ParseCommand::Exec => "exec",
            ParseCommand::Discard => "discard",
            ParseCommand::ReplConf(_) => "replconf",
            ParseCommand::Psync { .. } => "psync",
            ParseCommand::Wait { .. } => "wait",
            ParseCommand::Config(_) => "config",
            ParseCommand::Keys { .. } => "keys",
            ParseCommand::Echo { .. } => "echo",
            ParseCommand::Get { .. } => "get",
            ParseCommand::Set { .. } => "set",
            ParseCommand::LPush { .. } => "lpush",
            ParseCommand::RPush { .. } => "rpush",
            ParseCommand::LRange { .. } => "lrange",
            ParseCommand::LPop { .. } | ParseCommand::LPopMultiple { .. } => "lpop",
            ParseCommand::LLen { .. } => "llen",
            ParseCommand::Blpop { .. } => "blpop",
            ParseCommand::Type { .. } => "type",
            ParseCommand::Xadd { .. } => "xadd",
            ParseCommand::Xrange { .. } => "xrange",
            ParseCommand::Xread { .. } => "xread",
            ParseCommand::Incr { .. } => "incr",
            ParseCommand::Info { .. } => "info",
            ParseCommand::Subscribe { .. } => "subscribe",
            ParseCommand::UnSubscribe { .. } => "unsubscribe",
            ParseCommand::Publish { .. } => "publish",
            ParseCommand::ZADD { .. } => "zadd",
        };
        f.write_str(name)
    }
}

impl ParseCommand {
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            ParseCommand::Set { .. }
                | ParseCommand::LPush { .. }
                | ParseCommand::RPush { .. }
                | ParseCommand::LPop { .. }
                | ParseCommand::LPopMultiple { .. }
                | ParseCommand::Xadd { .. }
                | ParseCommand::Incr { .. }
        )
    }
}
