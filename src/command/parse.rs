use anyhow::Context;

use crate::{
    command::{ConfigArg, ParseCommand, ReplConf, SetField},
    resp::ser::to_string,
    stream::{parse_id, parse_start_end_id, parse_xread_id},
};

pub fn parse_get(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::Get { k: k.to_string() })
}

pub fn parse_ty(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::Type { k: k.to_string() })
}

pub fn parse_incr(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::Incr { k: k.to_string() })
}

pub fn parse_info(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::Info { k: k.to_string() })
}

pub fn parse_keys(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::Keys { k: k.to_string() })
}

pub fn parse_echo(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::Echo {
        k: to_string(&k).context("Serialize ECHO result")?,
    })
}

pub(crate) fn parse_subscribe(k: &str) -> Result<ParseCommand, anyhow::Error> {
    Ok(ParseCommand::Subscribe {
        name: k.to_string(),
    })
}
pub(crate) fn parse_unsubscribe(k: &str) -> Result<ParseCommand, anyhow::Error> {
    Ok(ParseCommand::UnSubscribe {
        name: k.to_string(),
    })
}

pub fn parse_conf(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let sub = args.next().context("Parse subcommand")?.to_string();
    let v = args.next().context("Parse value")?.to_string();

    let conf = match sub.as_str() {
        port if port.eq_ignore_ascii_case("listening-port") => {
            ReplConf::Port(v.parse().context("parse port")?)
        }
        // NOTE: currently we only support "psync2" capability, and hardcode it
        capa if capa.eq_ignore_ascii_case("capa") => ReplConf::Capa("psync2"),
        get if get.eq_ignore_ascii_case("getack") => ReplConf::GetAck,
        ack if ack.eq_ignore_ascii_case("ack") => {
            ReplConf::Ack(v.parse().context("parse ack offset")?)
        }
        _ => anyhow::bail!("Unexpected REPLCONF key: {sub}"),
    };

    Ok(ParseCommand::ReplConf(conf))
}

pub fn parse_config(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let sub = args.next().context("Parse subcommand")?.to_string();
    let k = args.next().context("Parse key")?.to_string();

    let conf = match sub.as_str() {
        get if get.eq_ignore_ascii_case("get") => ConfigArg::Get(k.parse().context("parse key")?),
        _ => anyhow::bail!("Unexpected REPLCONF key: {sub}"),
    };

    Ok(ParseCommand::Config(conf))
}

pub fn parse_wait(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let num = args
        .next()
        .context("Deser num")?
        .parse()
        .context("Parse num")?;
    let timeout = args
        .next()
        .context("Deser timeout")?
        .parse()
        .context("Parse timeout")?;

    Ok(ParseCommand::Wait { num, timeout })
}

pub fn parse_psync(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let id = args.next().context("Parse id")?.to_string();
    let offset = args.next().context("Parse offset")?.to_string();

    Ok(ParseCommand::Psync { id, offset })
}

pub fn parse_set(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let v = args.next().context("Parse value")?.to_string();

    let field = match args.next() {
        Some(s) => {
            let time = args.next().context("Parse time")?;

            match s {
                ex if ex.eq_ignore_ascii_case("EX") => {
                    Some(SetField::EX(time.parse().context("parse EX time")?))
                }
                px if px.eq_ignore_ascii_case("PX") => {
                    Some(SetField::PX(time.parse().context("parse PX time")?))
                }
                _ => todo!(),
            }
        }
        None => None,
    };

    Ok(ParseCommand::Set { k, v, field })
}

pub fn parse_lpop(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::LPop { k: k.to_string() })
}

pub fn parse_lpush_muti(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let n = args.next().context("Parse value")?.to_string();
    let n = n.parse::<usize>().context("Parse n")?;

    Ok(ParseCommand::LPopMultiple { k, n })
}

pub fn parse_llen(k: &str) -> anyhow::Result<ParseCommand> {
    Ok(ParseCommand::LLen { k: k.to_string() })
}

pub fn parse_lpush(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    // TODO: Ty should require be a string, not check here
    let v = args.map(|s| s.to_string()).collect();

    Ok(ParseCommand::LPush { k, v })
}

pub fn parse_rpush(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();

    // TODO: Ty should require be a string, not check here
    let v = args.map(|s| s.to_string()).collect();

    Ok(ParseCommand::RPush { k, v })
}

pub fn parse_lrange(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let start = args.next().context("Parse value")?.to_string();
    let start = start.parse::<isize>().context("Parse start")?;

    let end = args.next().context("Parse value")?.to_string();
    let end = end.parse::<isize>().context("Parse start")?;

    Ok(ParseCommand::LRange { k, start, end })
}

pub fn parse_blpop(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let n = args.next().context("Parse value")?.to_string();
    let timeout = n.parse::<f64>().context("Parse n")?;

    Ok(ParseCommand::Blpop { k, timeout })
}

pub fn parse_xadd(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let id = args.next().context("Parse id")?.to_string();

    let mut fields = Vec::with_capacity(args.size_hint().0);
    let (ms, seq) = parse_id(&id).context("Parse id into (ms, seq)")?;

    while let Some(key) = args.next() {
        let value = args.next().context("Parse value")?.to_string();
        fields.push((key.to_string(), value));
    }

    Ok(ParseCommand::Xadd { k, ms, seq, fields })
}

pub fn parse_xrange(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();

    let start = args.next().context("Parse start")?.to_string();
    let end = args.next().context("Parse end")?.to_string();

    let (start_ms, start_seq) = parse_start_end_id(&start, true).context("Parse start id")?;
    let (end_ms, end_seq) = parse_start_end_id(&end, false).context("Parse end id")?;

    Ok(ParseCommand::Xrange {
        k,
        start_ms,
        start_seq,
        end_ms,
        end_seq,
    })
}

pub fn parse_xread(args: &[&str]) -> anyhow::Result<ParseCommand> {
    let (timeout, args) = if args[0].eq_ignore_ascii_case("BLOCK") {
        let t = args[1].parse::<u64>().context("Parse timeout")?;
        anyhow::ensure!(
            args.len() > 2 && args[2].eq_ignore_ascii_case("STREAMS"),
            "Expected STREAMS after BLOCK timeout"
        );
        (Some(t), &args[3..])
    } else if args[0].eq_ignore_ascii_case("STREAMS") {
        (None, &args[1..])
    } else {
        anyhow::bail!("XREAD requires the first argument to be 'streams' or 'block'");
    };

    anyhow::ensure!(
        args.len() % 2 == 0,
        "XREAD requires an even number of arguments"
    );

    let (k, ids) = args.split_at(args.len() / 2);

    let ids = ids
        .iter()
        .map(|id| parse_xread_id(id))
        .collect::<anyhow::Result<Vec<_>>>()?;

    Ok(ParseCommand::Xread {
        timeout,
        k: k.iter().map(|k| k.to_string()).collect(),
        ids,
    })
}

pub(crate) fn parse_publish(args: &[&str]) -> Result<ParseCommand, anyhow::Error> {
    let name = args[0].to_string();
    let message = args[1].to_string();

    Ok(ParseCommand::Publish { name, message })
}

pub(crate) fn parse_zadd(args: &[&str]) -> Result<ParseCommand, anyhow::Error> {
    let mut args = args.iter();

    let k = args.next().context("Parse key")?.to_string();
    let score = args
        .next()
        .context("Parse score")?
        .parse()
        .context("Parse score to f64")?;
    let member = args.next().context("Parse member")?.to_string();

    Ok(ParseCommand::ZADD { k, score, member })
}
