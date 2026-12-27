//! Compressed record batches. Kafka's clients compress by default (the Go
//! client franz-go with snappy, the Java client as configured), so a
//! consumer must read gzip, snappy and lz4. zstd is not supported.

use crate::proto::Malformed;

/// The most a batch may decompress to.
const LIMIT: usize = 256 * 1024 * 1024;

/// How produced batches are compressed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Compression {
    /// Uncompressed, the default.
    #[default]
    None,
    /// gzip.
    Gzip,
}

impl Compression {
    /// The codec bits of a batch's attributes.
    pub(crate) fn attribute(self) -> i16 {
        match self {
            Compression::None => 0,
            Compression::Gzip => 1,
        }
    }

    pub(crate) fn compress(self, data: Vec<u8>) -> Vec<u8> {
        match self {
            Compression::None => data,
            Compression::Gzip => {
                let mut out = Vec::with_capacity(data.len() / 2 + 64);
                kinetio_http_compress::gzip(&mut kinetio_http_compress::Deflater::new(), &data, &mut out);
                out
            }
        }
    }
}

/// The records section of a batch whose codec is `codec`, decompressed.
pub(crate) fn decompress(codec: i16, data: &[u8]) -> Result<Vec<u8>, Malformed> {
    match codec {
        1 => {
            let mut out = Vec::with_capacity(data.len() * 4);
            kinetio_http_compress::gunzip(data, &mut out, LIMIT).map_err(|_| Malformed("bad gzip batch"))?;
            Ok(out)
        }
        2 => snappy_framed(data),
        3 => lz4_frame(data),
        4 => Err(Malformed("zstd-compressed batches are not supported; produce with gzip, snappy, lz4 or none")),
        _ => Err(Malformed("unknown compression codec")),
    }
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8], Malformed> {
    if data.len() < n {
        return Err(Malformed("truncated compressed data"));
    }
    let (head, rest) = data.split_at(n);
    *data = rest;
    Ok(head)
}

/// Snappy as Kafka carries it: one raw block, or the Java client's
/// "xerial" framing of length-prefixed blocks.
fn snappy_framed(data: &[u8]) -> Result<Vec<u8>, Malformed> {
    const XERIAL: &[u8] = b"\x82SNAPPY\x00";
    let Some(mut rest) = data.strip_prefix(XERIAL) else {
        let mut out = Vec::new();
        snappy(data, &mut out)?;
        return Ok(out);
    };
    take(&mut rest, 8)?; // version and compatible version
    let mut out = Vec::new();
    while !rest.is_empty() {
        let n = u32::from_be_bytes(take(&mut rest, 4)?.try_into().map_err(|_| Malformed("snappy"))?) as usize;
        snappy(take(&mut rest, n)?, &mut out)?;
    }
    Ok(out)
}

/// One raw snappy block, appended to `out`.
fn snappy(mut data: &[u8], out: &mut Vec<u8>) -> Result<(), Malformed> {
    let bad = || Malformed("bad snappy data");
    // The uncompressed length, a varint.
    let mut len = 0usize;
    for shift in (0..35).step_by(7) {
        let b = *take(&mut data, 1)?.first().ok_or_else(bad)?;
        len |= usize::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            break;
        }
    }
    if len > LIMIT {
        return Err(Malformed("snappy block too large"));
    }
    let start = out.len();
    out.reserve(len);
    while !data.is_empty() {
        let tag = take(&mut data, 1)?[0];
        let (copy_len, offset) = match tag & 3 {
            0 => {
                let mut n = usize::from(tag >> 2);
                if n >= 60 {
                    let bytes = take(&mut data, n - 59)?;
                    n = bytes.iter().rev().fold(0usize, |acc, b| (acc << 8) | usize::from(*b));
                }
                out.extend_from_slice(take(&mut data, n + 1)?);
                continue;
            }
            1 => (4 + usize::from((tag >> 2) & 7), (usize::from(tag >> 5) << 8) | usize::from(take(&mut data, 1)?[0])),
            2 => {
                let o = take(&mut data, 2)?;
                (1 + usize::from(tag >> 2), usize::from(u16::from_le_bytes([o[0], o[1]])))
            }
            _ => {
                let o = take(&mut data, 4)?;
                (1 + usize::from(tag >> 2), u32::from_le_bytes([o[0], o[1], o[2], o[3]]) as usize)
            }
        };
        copy_back(out, start, offset, copy_len).ok_or_else(bad)?;
    }
    if out.len() - start != len {
        return Err(bad());
    }
    Ok(())
}

/// Append `len` bytes copied from `offset` back, which may overlap what
/// is being written.
fn copy_back(out: &mut Vec<u8>, floor: usize, offset: usize, len: usize) -> Option<()> {
    if offset == 0 || offset > out.len() - floor || out.len() + len > floor + LIMIT {
        return None;
    }
    let from = out.len() - offset;
    for i in 0..len {
        let b = out[from + i];
        out.push(b);
    }
    Some(())
}

/// An LZ4 frame (magic `04 22 4D 18`).
fn lz4_frame(mut data: &[u8]) -> Result<Vec<u8>, Malformed> {
    let bad = || Malformed("bad lz4 frame");
    if take(&mut data, 4)? != [0x04, 0x22, 0x4d, 0x18] {
        return Err(bad());
    }
    let flg = take(&mut data, 1)?[0];
    take(&mut data, 1)?; // block maximum size
    if flg >> 6 != 1 {
        return Err(bad());
    }
    let block_checksum = flg & 0x10 != 0;
    if flg & 0x08 != 0 {
        take(&mut data, 8)?; // content size
    }
    if flg & 0x01 != 0 {
        take(&mut data, 4)?; // dictionary id
    }
    take(&mut data, 1)?; // header checksum
    let mut out = Vec::new();
    loop {
        let size = u32::from_le_bytes(take(&mut data, 4)?.try_into().map_err(|_| bad())?);
        if size == 0 {
            break;
        }
        let block = take(&mut data, (size & 0x7fff_ffff) as usize)?;
        if size & 0x8000_0000 != 0 {
            out.extend_from_slice(block);
        } else {
            lz4_block(block, &mut out).ok_or_else(bad)?;
        }
        if out.len() > LIMIT {
            return Err(Malformed("lz4 batch too large"));
        }
        if block_checksum {
            take(&mut data, 4)?;
        }
    }
    Ok(out)
}

/// One LZ4 block, appended to `out`; matches may reach into earlier
/// blocks of the frame, which are already in `out`.
fn lz4_block(mut data: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let more = |data: &mut &[u8], mut n: usize| -> Option<usize> {
        if n == 15 {
            loop {
                let (&b, rest) = data.split_first()?;
                *data = rest;
                n += usize::from(b);
                if b != 255 {
                    break;
                }
            }
        }
        Some(n)
    };
    while let Some((&token, rest)) = data.split_first() {
        data = rest;
        let lit = more(&mut data, usize::from(token >> 4))?;
        out.extend_from_slice(data.get(..lit)?);
        data = &data[lit..];
        if data.is_empty() {
            return Some(()); // the last sequence has literals only
        }
        let offset = usize::from(u16::from_le_bytes([*data.first()?, *data.get(1)?]));
        data = &data[2..];
        let len = more(&mut data, usize::from(token & 15))? + 4;
        copy_back(out, 0, offset, len)?;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gzip_round_trips() {
        let data = b"kakarot kakarot kakarot kakarot".repeat(20);
        let z = Compression::Gzip.compress(data.clone());
        assert!(z.len() < data.len());
        assert_eq!(decompress(1, &z).unwrap(), data);
    }

    /// Snappy's own format description: a literal, then a copy that
    /// overlaps itself.
    #[test]
    fn snappy_blocks() {
        // 12 bytes: literal "abcd" then copy length 8 at offset 4.
        let block = [12, 3 << 2, b'a', b'b', b'c', b'd', 0b0001_0001, 4];
        assert_eq!(decompress(2, &block).unwrap(), b"abcdabcdabcd");
        let mut framed = b"\x82SNAPPY\x00\0\0\0\x01\0\0\0\x01".to_vec();
        for _ in 0..2 {
            framed.extend_from_slice(&(block.len() as u32).to_be_bytes());
            framed.extend_from_slice(&block);
        }
        assert_eq!(decompress(2, &framed).unwrap(), b"abcdabcdabcd".repeat(2));
        assert!(decompress(2, &block[..5]).is_err());
    }

    #[test]
    fn lz4_frames() {
        // Literal "abcd", then a match of 8 at offset 4, then literal "!".
        let block = [0x44, b'a', b'b', b'c', b'd', 4, 0, 0x10, b'!'];
        let mut frame = vec![0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82];
        frame.extend_from_slice(&(block.len() as u32).to_le_bytes());
        frame.extend_from_slice(&block);
        frame.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(decompress(3, &frame).unwrap(), b"abcdabcdabcd!");
        assert!(decompress(4, &frame).is_err());
    }
}
