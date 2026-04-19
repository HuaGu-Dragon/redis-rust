use anyhow::Context;

pub mod handler;

pub fn parse_id(id: &str) -> anyhow::Result<(usize, Option<usize>)> {
    if id == "*" {
        Ok((
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .context("Get System Time")?
                .as_millis() as usize,
            None,
        ))
    } else {
        let (ms, seq) = id.split_once('-').context("Invalid XADD id format")?;

        let ms = if ms == "*" {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .context("Get System Timme")?
                .as_millis() as usize
        } else {
            ms.parse().context("Parse ms")?
        };

        let seq = if seq == "*" {
            None
        } else {
            Some(seq.parse().context("Parse seq")?)
        };

        Ok((ms, seq))
    }
}

pub fn parse_start_end_id(id: &str, is_start: bool) -> anyhow::Result<(usize, usize)> {
    if id == "-" && is_start {
        Ok((0, 0))
    } else if id == "+" && !is_start {
        Ok((usize::MAX, usize::MAX))
    } else if id == "-" || id == "+" {
        anyhow::bail!("Invalid ID: {} with is_start={}", id, is_start)
    } else {
        let (ms, seq) = id
            .split_once('-')
            .unwrap_or(if is_start { (id, "0") } else { (id, "*") });

        let ms = ms.parse().context("Parse ms")?;
        let seq = if seq == "*" {
            usize::MAX
        } else {
            seq.parse().context("Parse seq")?
        };

        Ok((ms, seq))
    }
}

pub fn parse_xread_id(id: &str) -> anyhow::Result<Option<(usize, usize)>> {
    if id == "$" {
        return Ok(None);
    }
    let Some((ms, seq)) = id.split_once('-') else {
        anyhow::bail!("Invalid ID: {}", id)
    };

    let ms = ms.parse().context("Parse ms")?;
    let seq = seq.parse().context("Parse seq")?;

    Ok(Some((ms, seq)))
}
