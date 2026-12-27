//! NATS nkeys: an Ed25519 seed written in base32 with a type prefix and a
//! CRC-16, and the user JWT that `.creds` files carry beside one.
//!
//! The server sends a nonce in `INFO`; the client signs it with the seed
//! and sends the signature in `CONNECT`, with the public key (nkey
//! authentication) or the JWT (decentralized authentication).

use kakarot::{Code, Error, Result};

const PREFIX_SEED: u8 = 18 << 3;
const PREFIX_USER: u8 = 20 << 3;
const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

fn invalid(why: &str) -> Error {
    Error::new(Code::INVALID, format!("nats nkey: {why}"))
}

/// CRC-16/XMODEM, as nkeys use it.
fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &b in data {
        crc ^= u16::from(b) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 { (crc << 1) ^ 0x1021 } else { crc << 1 };
        }
    }
    crc
}

fn base32_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len() * 8 / 5 + 1);
    let (mut acc, mut bits) = (0u32, 0u32);
    for &b in data {
        acc = (acc << 8) | u32::from(b);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(char::from(ALPHABET[((acc >> bits) & 31) as usize]));
        }
    }
    if bits > 0 {
        out.push(char::from(ALPHABET[((acc << (5 - bits)) & 31) as usize]));
    }
    out
}

fn base32_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 5 / 8);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.bytes() {
        let v = ALPHABET.iter().position(|&a| a == c)? as u32;
        acc = (acc << 5) | v;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

fn encode(prefix: &[u8], key: &[u8]) -> String {
    let mut raw = [prefix, key].concat();
    let crc = crc16(&raw);
    raw.extend_from_slice(&crc.to_le_bytes());
    base32_encode(&raw)
}

/// A user's key pair, from its seed (`SU...`).
pub struct KeyPair {
    pair: aws_lc_rs::signature::Ed25519KeyPair,
}

impl std::fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the seed.
        f.debug_struct("KeyPair").field("public", &self.public_key()).finish()
    }
}

impl KeyPair {
    /// The key pair whose seed is `seed`.
    ///
    /// # Errors
    /// `INVALID` when `seed` is not a user seed or its checksum is wrong.
    pub fn from_seed(seed: &str) -> Result<KeyPair> {
        let raw = base32_decode(seed.trim()).ok_or_else(|| invalid("not base32"))?;
        let [b0, b1, ..] = raw[..] else { return Err(invalid("too short")) };
        if raw.len() != 36 {
            return Err(invalid("wrong length"));
        }
        let (body, crc) = raw.split_at(34);
        if crc16(body).to_le_bytes() != crc {
            return Err(invalid("bad checksum"));
        }
        if b0 & 248 != PREFIX_SEED || (((b0 & 7) << 5) | ((b1 & 248) >> 3)) != PREFIX_USER {
            return Err(invalid("not a user seed (SU...)"));
        }
        let pair = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&body[2..]).map_err(|_| invalid("bad seed"))?;
        Ok(KeyPair { pair })
    }

    /// A new user key pair.
    ///
    /// # Errors
    /// `INTERNAL` if the system's randomness fails.
    pub fn generate() -> Result<KeyPair> {
        let seed = kakarot::encoding::random_bytes(32);
        let pair = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&seed).map_err(|_| Error::new(Code::INTERNAL, "nats nkey: cannot make a key"))?;
        Ok(KeyPair { pair })
    }

    /// The seed, `SU...`: the secret to store.
    #[must_use]
    pub fn seed(&self) -> String {
        use aws_lc_rs::encoding::AsBigEndian;
        let seed = self.pair.seed().and_then(|s| s.as_be_bytes()).map(|b| b.as_ref().to_vec()).unwrap_or_default();
        encode(&[PREFIX_SEED | (PREFIX_USER >> 5), (PREFIX_USER & 31) << 3], &seed)
    }

    /// The public key, `U...`: what the server's configuration names.
    #[must_use]
    pub fn public_key(&self) -> String {
        use aws_lc_rs::signature::KeyPair as _;
        encode(&[PREFIX_USER], self.pair.public_key().as_ref())
    }

    /// Sign the server's nonce, as `CONNECT`'s `sig` carries it.
    #[must_use]
    pub fn sign(&self, nonce: &[u8]) -> String {
        kakarot::encoding::base64url_encode(self.pair.sign(nonce).as_ref())
    }
}

/// What a `.creds` file holds: the user JWT and the seed that signs for it.
#[derive(Debug)]
pub struct Credentials {
    /// The user JWT.
    pub jwt: String,
    /// The user's key pair.
    pub key: KeyPair,
}

impl Credentials {
    /// Parse the text of a `.creds` file, as `nsc` writes it.
    ///
    /// # Errors
    /// `INVALID` when the JWT or the seed block is missing or bad.
    pub fn parse(text: &str) -> Result<Credentials> {
        let block = |name: &str| {
            let start = format!("-----BEGIN {name}-----");
            let after = text.split_once(start.as_str())?.1;
            let body = after.split("------").next()?;
            body.lines().map(str::trim).find(|l| !l.is_empty()).map(str::to_owned)
        };
        let jwt = block("NATS USER JWT").ok_or_else(|| invalid("no user JWT in the credentials"))?;
        let seed = block("USER NKEY SEED").ok_or_else(|| invalid("no seed in the credentials"))?;
        Ok(Credentials { jwt, key: KeyPair::from_seed(&seed)? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds_round_trip() {
        let k = KeyPair::generate().unwrap();
        let seed = k.seed();
        assert!(seed.starts_with("SU") && seed.len() == 58, "{seed}");
        assert!(k.public_key().starts_with('U') && k.public_key().len() == 56);
        let again = KeyPair::from_seed(&seed).unwrap();
        assert_eq!(again.public_key(), k.public_key());
        assert_eq!(again.sign(b"nonce"), k.sign(b"nonce"));
        let mut broken = seed.into_bytes();
        broken[20] = if broken[20] == b'A' { b'B' } else { b'A' };
        assert!(KeyPair::from_seed(std::str::from_utf8(&broken).unwrap()).is_err());
    }

    /// CRC-16/XMODEM's check value, and base32 both ways.
    #[test]
    fn known_vector() {
        assert_eq!(crc16(b"123456789"), 0x31C3);
        assert_eq!(base32_decode(&base32_encode(b"kakarot")).unwrap(), b"kakarot");
    }

    #[test]
    fn creds_files() {
        let k = KeyPair::generate().unwrap();
        let text = format!("-----BEGIN NATS USER JWT-----\neyJhbGc.payload.sig\n------END NATS USER JWT------\n\n************************* IMPORTANT *************************\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n", k.seed());
        let c = Credentials::parse(&text).unwrap();
        assert_eq!(c.jwt, "eyJhbGc.payload.sig");
        assert_eq!(c.key.public_key(), k.public_key());
        assert!(Credentials::parse("nothing").is_err());
    }
}
