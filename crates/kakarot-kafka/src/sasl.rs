//! SASL authentication: PLAIN and SCRAM (RFC 5802) with SHA-256 or SHA-512,
//! as Kafka's `SaslHandshake` and `SaslAuthenticate` carry it.

use kakarot::encoding::{base64_decode, base64_encode, hmac_sha256, hmac_sha512, random_bytes, sha256, sha512};
use kakarot::{Code, Error, Result};

/// How to authenticate to the brokers.
#[derive(Clone)]
pub struct Sasl {
    pub(crate) mechanism: Mechanism,
    pub(crate) user: String,
    pub(crate) password: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl std::fmt::Debug for Sasl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the password.
        f.debug_struct("Sasl").field("mechanism", &self.name()).field("user", &self.user).finish_non_exhaustive()
    }
}

impl Sasl {
    /// `PLAIN`: the password in the clear, so use it only over TLS.
    #[must_use]
    pub fn plain(user: &str, password: &str) -> Sasl {
        Sasl { mechanism: Mechanism::Plain, user: user.into(), password: password.into() }
    }

    /// `SCRAM-SHA-256`.
    #[must_use]
    pub fn scram_sha256(user: &str, password: &str) -> Sasl {
        Sasl { mechanism: Mechanism::ScramSha256, user: user.into(), password: password.into() }
    }

    /// `SCRAM-SHA-512`.
    #[must_use]
    pub fn scram_sha512(user: &str, password: &str) -> Sasl {
        Sasl { mechanism: Mechanism::ScramSha512, user: user.into(), password: password.into() }
    }

    /// The mechanism's name, as the handshake sends it.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self.mechanism {
            Mechanism::Plain => "PLAIN",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
            Mechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    /// A conversation: the messages to send, one per server message.
    pub(crate) fn start(&self) -> Conversation {
        let nonce = base64_encode(&random_bytes(18));
        Conversation { sasl: self.clone(), nonce, step: 0, expect: None, bare: String::new() }
    }
}

pub(crate) struct Conversation {
    sasl: Sasl,
    nonce: String,
    step: u8,
    bare: String,
    /// The server signature its final message must carry.
    expect: Option<Vec<u8>>,
}

fn refused(why: &str) -> Error {
    Error::new(Code::UNAUTHORIZED, format!("kafka: SASL: {why}"))
}

fn hash(m: Mechanism, data: &[u8]) -> Vec<u8> {
    if m == Mechanism::ScramSha512 { sha512(data).to_vec() } else { sha256(data).to_vec() }
}

fn hmac(m: Mechanism, key: &[u8], data: &[u8]) -> Vec<u8> {
    if m == Mechanism::ScramSha512 { hmac_sha512(key, data).to_vec() } else { hmac_sha256(key, data).to_vec() }
}

/// PBKDF2 with HMAC, one block: SCRAM's `Hi`.
fn hi(m: Mechanism, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut u = hmac(m, password, &[salt, &1u32.to_be_bytes()].concat());
    let mut out = u.clone();
    for _ in 1..iterations {
        u = hmac(m, password, &u);
        out.iter_mut().zip(&u).for_each(|(o, b)| *o ^= b);
    }
    out
}

/// `=` and `,` are escaped in a SCRAM user name.
fn saslname(user: &str) -> String {
    user.replace('=', "=3D").replace(',', "=2C")
}

impl Conversation {
    /// The client's next message, given the server's last (empty at
    /// first); `None` when the conversation is over.
    pub(crate) fn next(&mut self, server: &[u8]) -> Result<Option<Vec<u8>>> {
        let m = self.sasl.mechanism;
        self.step += 1;
        match (m, self.step) {
            (Mechanism::Plain, 1) => Ok(Some(format!("\0{}\0{}", self.sasl.user, self.sasl.password).into_bytes())),
            (Mechanism::Plain, _) => Ok(None),
            (_, 1) => {
                self.bare = format!("n={},r={}", saslname(&self.sasl.user), self.nonce);
                Ok(Some(format!("n,,{}", self.bare).into_bytes()))
            }
            (_, 2) => {
                let first = std::str::from_utf8(server).map_err(|_| refused("bad server-first message"))?;
                let attr = |k: &str| first.split(',').find_map(|kv| kv.strip_prefix(k).and_then(|v| v.strip_prefix('=')));
                let (Some(nonce), Some(salt), Some(iter)) = (attr("r"), attr("s"), attr("i")) else { return Err(refused("bad server-first message")) };
                if !nonce.starts_with(&self.nonce) {
                    return Err(refused("the server's nonce does not extend ours"));
                }
                let salt = base64_decode(salt).ok_or_else(|| refused("bad salt"))?;
                let iterations: u32 = iter.parse().map_err(|_| refused("bad iteration count"))?;
                if !(1..=1_000_000).contains(&iterations) {
                    return Err(refused("unreasonable iteration count"));
                }
                let salted = hi(m, self.sasl.password.as_bytes(), &salt, iterations);
                let client_key = hmac(m, &salted, b"Client Key");
                let stored = hash(m, &client_key);
                let without_proof = format!("c=biws,r={nonce}");
                let auth = format!("{},{first},{without_proof}", self.bare);
                let sig = hmac(m, &stored, auth.as_bytes());
                let proof: Vec<u8> = client_key.iter().zip(&sig).map(|(a, b)| a ^ b).collect();
                let server_key = hmac(m, &salted, b"Server Key");
                self.expect = Some(hmac(m, &server_key, auth.as_bytes()));
                Ok(Some(format!("{without_proof},p={}", base64_encode(&proof)).into_bytes()))
            }
            (_, _) => {
                let last = std::str::from_utf8(server).map_err(|_| refused("bad server-final message"))?;
                if let Some(e) = last.strip_prefix("e=") {
                    return Err(refused(e));
                }
                let v = last.strip_prefix("v=").and_then(base64_decode).ok_or_else(|| refused("bad server-final message"))?;
                if Some(v) != self.expect.take() {
                    return Err(refused("the server's signature is wrong"));
                }
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677's SCRAM-SHA-256 example, with its client nonce.
    #[test]
    fn scram_sha256_rfc7677() {
        let mut c = Sasl::scram_sha256("user", "pencil").start();
        c.nonce = "rOprNGfwEbeRWgbNEkqO".into();
        assert_eq!(c.next(b"").unwrap().unwrap(), b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let first = b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let fin = String::from_utf8(c.next(first).unwrap().unwrap()).unwrap();
        assert_eq!(fin, "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
        assert!(c.next(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=").unwrap().is_none());
    }

    #[test]
    fn scram_rejects_a_bad_server() {
        let mut c = Sasl::scram_sha512("user", "pencil").start();
        c.next(b"").unwrap();
        assert!(c.next(b"r=someone-else,s=AAAA,i=4096").is_err());
        let mut c = Sasl::scram_sha256("user", "pencil").start();
        c.nonce = "rOprNGfwEbeRWgbNEkqO".into();
        c.next(b"").unwrap();
        c.next(b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096").unwrap();
        assert!(c.next(b"v=AAAA").is_err());
    }

    #[test]
    fn plain() {
        let mut c = Sasl::plain("u", "p").start();
        assert_eq!(c.next(b"").unwrap().unwrap(), b"\0u\0p");
        assert!(c.next(b"").unwrap().is_none());
        assert!(!format!("{:?}", Sasl::plain("u", "secret")).contains("secret"));
    }
}
