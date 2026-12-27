//! Kafka's binary encoding: primitives, record batches (v2), CRC-32C and
//! the default partitioner's murmur2.

use std::fmt;

use crate::codec::Compression;

/// A malformed response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Malformed(pub &'static str);

impl fmt::Display for Malformed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "malformed kafka response: {}", self.0)
    }
}

/// Builds a request body.
#[derive(Default)]
pub struct W(pub Vec<u8>);

#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
impl W {
    pub fn i8(&mut self, v: i8) -> &mut Self {
        self.0.push(v as u8);
        self
    }
    pub fn i16(&mut self, v: i16) -> &mut Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i32(&mut self, v: i32) -> &mut Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i64(&mut self, v: i64) -> &mut Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn str(&mut self, s: &str) -> &mut Self {
        self.i16(s.len() as i16);
        self.0.extend_from_slice(s.as_bytes());
        self
    }
    pub fn nstr(&mut self, s: Option<&str>) -> &mut Self {
        match s {
            Some(s) => self.str(s),
            None => self.i16(-1),
        }
    }
    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.i32(b.len() as i32);
        self.0.extend_from_slice(b);
        self
    }
    pub fn len(&mut self, n: usize) -> &mut Self {
        self.i32(n as i32)
    }
    pub fn varint(&mut self, v: i64) -> &mut Self {
        let mut z = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            if z < 0x80 {
                self.0.push(z as u8);
                return self;
            }
            self.0.push((z as u8 & 0x7f) | 0x80);
            z >>= 7;
        }
    }
    pub fn vbytes(&mut self, b: Option<&[u8]>) -> &mut Self {
        match b {
            None => self.varint(-1),
            Some(b) => {
                self.varint(b.len() as i64);
                self.0.extend_from_slice(b);
                self
            }
        }
    }
}

/// Reads a response body.
pub struct R<'a>(pub &'a [u8]);

impl<'a> R<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], Malformed> {
        if self.0.len() < n {
            return Err(Malformed("short"));
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    pub fn i8(&mut self) -> Result<i8, Malformed> {
        Ok(i8::from_be_bytes([self.take(1)?[0]]))
    }
    pub fn i16(&mut self) -> Result<i16, Malformed> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }
    pub fn i32(&mut self) -> Result<i32, Malformed> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub fn i64(&mut self) -> Result<i64, Malformed> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes(b.try_into().map_err(|_| Malformed("short"))?))
    }
    pub fn str(&mut self) -> Result<String, Malformed> {
        Ok(self.nstr()?.unwrap_or_default())
    }
    pub fn nstr(&mut self) -> Result<Option<String>, Malformed> {
        let n = self.i16()?;
        if n < 0 {
            return Ok(None);
        }
        let b = self.take(usize::try_from(n).map_err(|_| Malformed("length"))?)?;
        Ok(Some(String::from_utf8_lossy(b).into_owned()))
    }
    pub fn nbytes(&mut self) -> Result<Option<&'a [u8]>, Malformed> {
        let n = self.i32()?;
        if n < 0 {
            return Ok(None);
        }
        self.take(usize::try_from(n).map_err(|_| Malformed("length"))?).map(Some)
    }
    pub fn bytes(&mut self) -> Result<&'a [u8], Malformed> {
        Ok(self.nbytes()?.unwrap_or_default())
    }
    /// An array length; a null array is empty.
    pub fn len(&mut self) -> Result<usize, Malformed> {
        let n = self.i32()?;
        if n > 1_000_000 {
            return Err(Malformed("array too long"));
        }
        Ok(usize::try_from(n).unwrap_or(0))
    }
    pub fn varint(&mut self) -> Result<i64, Malformed> {
        let mut z: u64 = 0;
        for shift in (0..64).step_by(7) {
            let b = self.take(1)?[0];
            z |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                #[allow(clippy::cast_possible_wrap)]
                return Ok((z >> 1) as i64 ^ -((z & 1) as i64));
            }
        }
        Err(Malformed("varint"))
    }
    pub fn vbytes(&mut self) -> Result<Option<&'a [u8]>, Malformed> {
        let n = self.varint()?;
        if n < 0 {
            return Ok(None);
        }
        self.take(usize::try_from(n).map_err(|_| Malformed("length"))?).map(Some)
    }
}

const fn crc_table() -> [u32; 256] {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        #[allow(clippy::cast_possible_truncation)]
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { 0x82F6_3B78 ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
}

static CRC: [u32; 256] = crc_table();

/// CRC-32C (Castagnoli), as record batches use.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for b in data {
        c = CRC[((c ^ u32::from(*b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

/// Kafka's murmur2, so keys land on the partitions the Java client picks.
#[must_use]
pub fn murmur2(data: &[u8]) -> i32 {
    const M: u32 = 0x5bd1_e995;
    #[allow(clippy::cast_possible_truncation)]
    let mut h: u32 = 0x9747_b28c ^ data.len() as u32;
    let chunks = data.chunks_exact(4);
    let tail = chunks.remainder();
    for c in chunks {
        let mut k = u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
        k = k.wrapping_mul(M);
        k ^= k >> 24;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if tail.len() >= 3 {
        h ^= u32::from(tail[2]) << 16;
    }
    if tail.len() >= 2 {
        h ^= u32::from(tail[1]) << 8;
    }
    if !tail.is_empty() {
        h ^= u32::from(tail[0]);
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    #[allow(clippy::cast_possible_wrap)]
    let v = h as i32;
    v
}

/// The partition the Java client's default partitioner picks for `key`.
#[must_use]
pub fn partition_for(key: &[u8], partitions: usize) -> usize {
    #[allow(clippy::cast_sign_loss)]
    let h = (murmur2(key) & 0x7fff_ffff) as usize;
    h % partitions.max(1)
}

/// One record, decoded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Record {
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub headers: Vec<(String, Vec<u8>)>,
}

/// A record batch (v2) holding `records`, compressed as `compression`.
#[must_use]
pub fn encode_batch(records: &[Record], now_ms: i64, compression: Compression) -> Vec<u8> {
    let mut body = W::default();
    body.i16(compression.attribute()) // attributes: the codec, create time
        .i32(i32::try_from(records.len().saturating_sub(1)).unwrap_or(0))
        .i64(now_ms)
        .i64(now_ms)
        .i64(-1) // producer id
        .i16(-1) // producer epoch
        .i32(-1) // base sequence
        .len(records.len());
    let mut recs = W::default();
    for (i, r) in records.iter().enumerate() {
        let mut rec = W::default();
        rec.i8(0).varint(0).varint(i64::try_from(i).unwrap_or(0)).vbytes(r.key.as_deref()).vbytes(Some(&r.value)).varint(i64::try_from(r.headers.len()).unwrap_or(0));
        for (k, v) in &r.headers {
            rec.vbytes(Some(k.as_bytes())).vbytes(Some(v));
        }
        recs.varint(i64::try_from(rec.0.len()).unwrap_or(0));
        recs.0.extend_from_slice(&rec.0);
    }
    body.0.extend_from_slice(&compression.compress(recs.0));
    let crc = crc32c(&body.0);
    let mut out = W::default();
    out.i64(0) // base offset
        .i32(i32::try_from(4 + 1 + 4 + body.0.len()).unwrap_or(i32::MAX)) // batch length: after this field
        .i32(-1) // partition leader epoch
        .i8(2); // magic
    out.0.extend_from_slice(&crc.to_be_bytes());
    out.0.extend_from_slice(&body.0);
    out.0
}

/// The records of a fetch response's record set from `from` on, and the
/// offset to fetch next. A batch cut off at the end of the set is left
/// for the next fetch.
///
/// # Errors
/// A malformed batch, or one compressed with zstd.
pub fn decode_batches(mut set: &[u8], from: i64) -> Result<(Vec<Record>, i64), Malformed> {
    let mut out = Vec::new();
    let mut next = from;
    while set.len() >= 12 {
        let mut r = R(set);
        let base = r.i64()?;
        let len = usize::try_from(r.i32()?).map_err(|_| Malformed("batch length"))?;
        if set.len() < 12 + len {
            break;
        }
        let mut b = R(&set[12..12 + len]);
        set = &set[12 + len..];
        b.i32()?; // partition leader epoch
        if b.i8()? != 2 {
            return Err(Malformed("only record batch v2 is supported"));
        }
        let crc = u32::from_be_bytes(b.take(4)?.try_into().map_err(|_| Malformed("crc"))?);
        if crc32c(b.0) != crc {
            return Err(Malformed("record batch CRC mismatch"));
        }
        let attrs = b.i16()?;
        let last_delta = b.i32()?;
        b.take(8 + 8 + 8 + 2 + 4)?;
        let count = b.len()?;
        next = next.max(base + i64::from(last_delta) + 1);
        if attrs & 0x20 != 0 {
            continue; // a transaction marker
        }
        let inflated;
        if attrs & 0x7 != 0 {
            inflated = crate::codec::decompress(attrs & 0x7, b.0)?;
            b = R(&inflated);
        }
        for _ in 0..count {
            let n = usize::try_from(b.varint()?).map_err(|_| Malformed("record length"))?;
            let mut rec = R(b.take(n)?);
            rec.i8()?;
            rec.varint()?;
            let offset = base + rec.varint()?;
            let key = rec.vbytes()?.map(<[u8]>::to_vec);
            let value = rec.vbytes()?.unwrap_or_default().to_vec();
            let hn = rec.varint()?;
            let mut headers = Vec::new();
            for _ in 0..hn {
                let k = String::from_utf8_lossy(rec.vbytes()?.unwrap_or_default()).into_owned();
                headers.push((k, rec.vbytes()?.unwrap_or_default().to_vec()));
            }
            if offset >= from {
                out.push(Record { offset, key, value, headers });
            }
        }
    }
    Ok((out, next))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksums_and_hashes() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        // Values from the Java client's partitioner tests.
        assert_eq!(murmur2(b"21"), -973_932_308);
        assert_eq!(murmur2(b"foobar"), -790_332_482);
        assert_eq!(murmur2(b"a-little-bit-long-string"), -985_981_536);
        assert_eq!(murmur2(b""), 275_646_681);
    }

    #[test]
    fn batches_round_trip() {
        let recs = vec![
            Record { offset: 0, key: Some(b"k".to_vec()), value: b"v1".to_vec(), headers: vec![("h".into(), b"x".to_vec())] },
            Record { offset: 1, key: None, value: b"v2".to_vec(), headers: vec![] },
        ];
        let mut b = encode_batch(&recs, 1, Compression::None);
        b[..8].copy_from_slice(&10i64.to_be_bytes()); // as the broker assigns
        let (got, next) = decode_batches(&b, 11).unwrap();
        assert_eq!(next, 12);
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].offset, got[0].value.as_slice()), (11, b"v2".as_slice()));
        let (got, _) = decode_batches(&b[..b.len() - 1], 0).unwrap();
        assert!(got.is_empty());
        let z = encode_batch(&recs, 1, Compression::Gzip);
        let (got, next) = decode_batches(&z, 0).unwrap();
        assert_eq!((got.len(), next, got[0].headers[0].1.as_slice()), (2, 2, b"x".as_slice()));
        let mut w = W::default();
        w.varint(-1).varint(300).varint(i64::MIN);
        let mut r = R(&w.0);
        assert_eq!((r.varint().unwrap(), r.varint().unwrap(), r.varint().unwrap()), (-1, 300, i64::MIN));
    }
}
