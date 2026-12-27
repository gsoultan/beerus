//! A client connection, over plain TCP or, with the `tls` feature, TLS.
//! The PostgreSQL, NATS and Kafka clients talk through it, so each gets
//! TLS the same way.
//!
//! Like `kinetio::net::TcpStream`, reads and writes take `&self` and pass
//! buffers by value, so one task can read while another writes.

use std::io;
#[cfg(feature = "tls")]
use std::sync::Arc;

use kinetio::net::TcpStream;

/// What a TLS client trusts. Build it once and share it.
#[derive(Clone)]
pub struct TlsConfig {
    #[cfg(feature = "tls")]
    inner: Arc<kinetio_http_tls::rustls::ClientConfig>,
    #[cfg(not(feature = "tls"))]
    _none: (),
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TlsConfig")
    }
}

#[cfg_attr(feature = "tls", allow(dead_code))]
fn no_tls() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "TLS needs kakarot's `tls` feature")
}

#[cfg(feature = "tls")]
mod verify {
    use kinetio_http_tls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use kinetio_http_tls::rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
    use kinetio_http_tls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use kinetio_http_tls::rustls::{DigitallySignedStruct, Error, SignatureScheme};

    /// Encrypts without checking who the server is: PostgreSQL's
    /// `sslmode=require`. Signatures are still checked, so the session key
    /// is the server's.
    #[derive(Debug)]
    pub struct Unverified(pub std::sync::Arc<CryptoProvider>);

    impl ServerCertVerifier for Unverified {
        fn verify_server_cert(&self, _: &CertificateDer<'_>, _: &[CertificateDer<'_>], _: &ServerName<'_>, _: &[u8], _: UnixTime) -> Result<ServerCertVerified, Error> {
            Ok(ServerCertVerified::assertion())
        }
        fn verify_tls12_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> {
            verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
        }
        fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> {
            verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
        }
        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }
}

impl TlsConfig {
    /// Trust the operating system's root certificates (`SSL_CERT_FILE`, or
    /// the usual locations).
    ///
    /// # Errors
    /// Without the `tls` feature, or when no bundle is found.
    pub fn system() -> io::Result<TlsConfig> {
        #[cfg(feature = "tls")]
        {
            let c = kinetio_http_tls::ClientConfig::system().map_err(io::Error::other)?;
            Ok(TlsConfig::from_rustls(without_alpn(c.rustls())))
        }
        #[cfg(not(feature = "tls"))]
        Err(no_tls())
    }

    /// Trust the certificates in `pem`, and no others.
    ///
    /// # Errors
    /// Without the `tls` feature, or when `pem` holds no usable
    /// certificate.
    pub fn with_roots_pem(pem: &str) -> io::Result<TlsConfig> {
        #[cfg(feature = "tls")]
        {
            let c = kinetio_http_tls::ClientConfig::with_roots_pem(pem).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            Ok(TlsConfig::from_rustls(without_alpn(c.rustls())))
        }
        #[cfg(not(feature = "tls"))]
        {
            let _ = pem;
            Err(no_tls())
        }
    }

    /// Encrypt, but accept any certificate. Only for a server reached over
    /// a network you trust, as PostgreSQL's `sslmode=require` does.
    ///
    /// # Errors
    /// Without the `tls` feature.
    pub fn unverified() -> io::Result<TlsConfig> {
        #[cfg(feature = "tls")]
        {
            use kinetio_http_tls::rustls;
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let c = rustls::ClientConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .map_err(io::Error::other)?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verify::Unverified(provider)))
                .with_no_client_auth();
            Ok(TlsConfig::from_rustls(c))
        }
        #[cfg(not(feature = "tls"))]
        Err(no_tls())
    }

    /// Use a rustls configuration as it is: client certificates, other
    /// roots, other protocols.
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn from_rustls(c: kinetio_http_tls::rustls::ClientConfig) -> TlsConfig {
        TlsConfig { inner: Arc::new(c) }
    }
}

#[cfg(feature = "tls")]
fn without_alpn(c: &Arc<kinetio_http_tls::rustls::ClientConfig>) -> kinetio_http_tls::rustls::ClientConfig {
    let mut c = (**c).clone();
    c.alpn_protocols.clear();
    c
}

/// A connection to a server.
pub struct Conn {
    tcp: TcpStream,
    #[cfg(feature = "tls")]
    tls: Option<tls::Session>,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn").field("tls", &self.is_tls()).finish()
    }
}

impl Conn {
    /// Connect to `host:port` over plain TCP, with Nagle off.
    ///
    /// # Errors
    /// The connection's.
    pub async fn connect(host: &str, port: u16) -> io::Result<Conn> {
        let tcp = TcpStream::connect_host(host, port).await?;
        let _ = tcp.set_nodelay(true);
        Ok(Conn::plain(tcp))
    }

    /// Plain TCP over `tcp`.
    #[must_use]
    pub fn plain(tcp: TcpStream) -> Conn {
        Conn {
            tcp,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Start TLS on this connection, to a server called `host`, and finish
    /// the handshake. Protocols that negotiate TLS first (PostgreSQL's
    /// `SSLRequest`, NATS's `INFO`) call it after that exchange.
    ///
    /// # Errors
    /// Without the `tls` feature; an untrusted certificate or one that
    /// does not name `host`; a lost connection.
    pub async fn start_tls(self, config: &TlsConfig, host: &str) -> io::Result<Conn> {
        #[cfg(feature = "tls")]
        {
            let s = tls::Session::client(&config.inner, host)?;
            let c = Conn { tcp: self.tcp, tls: Some(s) };
            if let Some(s) = &c.tls {
                s.handshake(&c.tcp).await?;
            }
            Ok(c)
        }
        #[cfg(not(feature = "tls"))]
        {
            let _ = (config, host);
            drop(self);
            Err(no_tls())
        }
    }

    /// Whether the connection is encrypted.
    #[must_use]
    pub fn is_tls(&self) -> bool {
        #[cfg(feature = "tls")]
        return self.tls.is_some();
        #[cfg(not(feature = "tls"))]
        false
    }

    /// Read what has arrived, appending it to `buf`; `Ok(0)` at the end.
    pub async fn read(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        #[cfg(feature = "tls")]
        if let Some(s) = &self.tls {
            return s.read(&self.tcp, buf).await;
        }
        self.tcp.read(buf).await
    }

    /// Write all of `buf`.
    pub async fn write_all(&self, buf: Vec<u8>) -> (io::Result<()>, Vec<u8>) {
        #[cfg(feature = "tls")]
        if let Some(s) = &self.tls {
            let r = s.write_all(&self.tcp, &buf).await;
            return (r, buf);
        }
        self.tcp.write_all(buf).await
    }

    /// Shut the socket down both ways, which also ends a pending read.
    pub fn shutdown(&self) {
        let _ = self.tcp.shutdown(std::net::Shutdown::Both);
    }
}

#[cfg(feature = "tls")]
mod tls {
    //! The TLS session over a TCP stream, pumped by hand: ciphertext in
    //! from the socket, plaintext out, and the other way round.

    use std::cell::{Cell, RefCell};
    use std::future::poll_fn;
    use std::io;
    use std::sync::Arc;
    use std::task::{Poll, Waker};

    use kinetio::net::TcpStream;
    use kinetio_http_tls::rustls::{self, pki_types::ServerName, ClientConnection};

    /// Ciphertext read at a time: one full record.
    const READ: usize = 17 * 1024;
    /// Plaintext encrypted and sent at a time.
    const WRITE: usize = 64 * 1024;

    pub struct Session {
        tls: RefCell<ClientConnection>,
        /// Ciphertext read and not yet fed to the session.
        pending: RefCell<Vec<u8>>,
        writing: Cell<bool>,
        waiters: RefCell<Vec<Waker>>,
    }

    struct Writing<'a>(&'a Session);

    impl Drop for Writing<'_> {
        fn drop(&mut self) {
            self.0.writing.set(false);
            let waiters = std::mem::take(&mut *self.0.waiters.borrow_mut());
            waiters.into_iter().for_each(Waker::wake);
        }
    }

    impl Session {
        pub fn client(config: &Arc<rustls::ClientConfig>, host: &str) -> io::Result<Session> {
            let name = ServerName::try_from(host.to_owned()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            let c = ClientConnection::new(config.clone(), name).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            Ok(Session { tls: RefCell::new(c), pending: RefCell::new(Vec::with_capacity(READ)), writing: Cell::new(false), waiters: RefCell::new(Vec::new()) })
        }

        async fn lock(&self) -> Writing<'_> {
            poll_fn(|cx| {
                if self.writing.replace(true) {
                    self.waiters.borrow_mut().push(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Ready(())
            })
            .await;
            Writing(self)
        }

        /// Send everything the session has produced.
        async fn flush(&self, tcp: &TcpStream) -> io::Result<()> {
            if !self.tls.borrow().wants_write() {
                return Ok(());
            }
            let _writing = self.lock().await;
            loop {
                let mut out = Vec::new();
                {
                    let mut tls = self.tls.borrow_mut();
                    while tls.wants_write() {
                        tls.write_tls(&mut out)?;
                    }
                }
                if out.is_empty() {
                    return Ok(());
                }
                let (r, _) = tcp.write_all(out).await;
                r?;
            }
        }

        /// Feed buffered ciphertext in while the session will take it: it
        /// holds a bounded amount of plaintext, so the rest waits until
        /// the reader drains it.
        fn feed(&self) -> io::Result<()> {
            let mut pending = self.pending.borrow_mut();
            let mut tls = self.tls.borrow_mut();
            let mut input = pending.as_slice();
            let mut result = Ok(());
            while !input.is_empty() && tls.wants_read() {
                if let Err(e) = tls.read_tls(&mut input) {
                    result = Err(e);
                    break;
                }
                if let Err(e) = tls.process_new_packets() {
                    result = Err(io::Error::new(io::ErrorKind::InvalidData, e));
                    break;
                }
            }
            let used = pending.len() - input.len();
            pending.drain(..used);
            result
        }

        /// Read ciphertext once and feed it in; false at the end of the
        /// stream.
        async fn pull(&self, tcp: &TcpStream) -> io::Result<bool> {
            let mut buf = std::mem::take(&mut *self.pending.borrow_mut());
            buf.reserve(READ);
            let (r, buf) = tcp.read(buf).await;
            *self.pending.borrow_mut() = buf;
            if r? == 0 {
                return Ok(false);
            }
            let outcome = self.feed();
            // Our handshake flight, a key update, or the alert for a
            // failure: send it whatever happened.
            let flushed = self.flush(tcp).await;
            outcome?;
            flushed?;
            Ok(true)
        }

        pub async fn handshake(&self, tcp: &TcpStream) -> io::Result<()> {
            loop {
                self.flush(tcp).await?;
                if !self.tls.borrow().is_handshaking() {
                    return Ok(());
                }
                if !self.pull(tcp).await? {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            }
        }

        pub async fn read(&self, tcp: &TcpStream, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
            loop {
                {
                    let mut tls = self.tls.borrow_mut();
                    let start = buf.len();
                    buf.resize(start + READ, 0);
                    let got = io::Read::read(&mut tls.reader(), &mut buf[start..]);
                    match got {
                        Ok(n) => {
                            buf.truncate(start + n);
                            // 0 means the peer sent close_notify.
                            return (Ok(n), buf);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => buf.truncate(start),
                        Err(e) => {
                            buf.truncate(start);
                            return (Err(e), buf);
                        }
                    }
                }
                if !self.pending.borrow().is_empty() {
                    if let Err(e) = self.feed() {
                        return (Err(e), buf);
                    }
                    if let Err(e) = self.flush(tcp).await {
                        return (Err(e), buf);
                    }
                    continue;
                }
                match self.pull(tcp).await {
                    Ok(true) => {}
                    Ok(false) => return (Ok(0), buf),
                    Err(e) => return (Err(e), buf),
                }
            }
        }

        pub async fn write_all(&self, tcp: &TcpStream, data: &[u8]) -> io::Result<()> {
            // rustls buffers a bounded amount of ciphertext: hand it what
            // it accepts, send that, and go on.
            let mut rest = data;
            while !rest.is_empty() {
                let chunk = &rest[..rest.len().min(WRITE)];
                let n = io::Write::write(&mut self.tls.borrow_mut().writer(), chunk)?;
                rest = &rest[n..];
                self.flush(tcp).await?;
            }
            Ok(())
        }
    }
}
