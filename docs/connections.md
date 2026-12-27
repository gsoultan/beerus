# Connections: TLS and authentication

The PostgreSQL, NATS and Kafka clients share one connection type, `kakarot::net::Conn`: plain TCP, or TLS through rustls when the crate's `tls` feature is on. Without the feature everything builds, and asking for TLS is an error that names the feature.

```toml
kakarot-postgres = { version = "0.1", features = ["tls"] }
kakarot-nats = { version = "0.1", features = ["tls", "nkeys"] }
kakarot-kafka = { version = "0.1", features = ["tls"] }
```

What to trust is a `kakarot::net::TlsConfig`, built once and shared:

| Constructor | Trusts |
|---|---|
| `TlsConfig::system()` | the operating system's roots (`SSL_CERT_FILE`, or the usual Linux bundles) |
| `TlsConfig::with_roots_pem(pem)` | the certificates in `pem`, and no others: a private CA |
| `TlsConfig::unverified()` | any certificate. Encrypts, but does not check who answers; only for a network you trust |
| `TlsConfig::from_rustls(config)` | a rustls `ClientConfig` as it is: client certificates, other roots |

Every verified connection also checks that the certificate names the host connected to.

## PostgreSQL

The connection string's `sslmode` and `sslrootcert` work as in libpq:

| `sslmode` | Does |
|---|---|
| `disable`, `allow` | plain text |
| `prefer` (default) | TLS when the server offers it and the `tls` feature is on, without checking the certificate; plain text otherwise |
| `require` | TLS or nothing; the certificate is checked only when `sslrootcert` names the roots |
| `verify-ca`, `verify-full` | TLS, the certificate checked against `sslrootcert` or the system's roots, and the host name too (for `verify-ca` as well) |

```text
postgres://app:secret@db.internal:5432/orders?sslmode=verify-full&sslrootcert=/etc/ssl/db-ca.pem
```

Authentication is SCRAM-SHA-256, MD5 or a clear-text password, as the server asks.

## NATS

A `tls://` URL connects over TLS with the system's roots; `Broker::tls` sets the roots. A server that requires TLS gets it even from a `nats://` URL.

```rust
let broker = Broker::new("tls://nats.internal:4222", "ORDERS")?
    .tls(TlsConfig::with_roots_pem(&ca)?)
    .credentials("/etc/nats/billing.creds")?; // or .nkey("SU...")?
```

| Authentication | How |
|---|---|
| user and password | `nats://user:pass@host` |
| token | `nats://token@host` |
| nkey | `Broker::nkey(seed)`, with the `nkeys` feature: the seed (`SU...`) signs the server's nonce |
| decentralized (JWT) | `Broker::credentials(path)`, with the `nkeys` feature: the `.creds` file `nsc` writes |

`kakarot_nats::KeyPair::generate()` makes a new user key; `public_key()` is what the server's configuration names and `seed()` is the secret to store.

## Kafka

```rust
let broker = Broker::new(&["kafka-1.internal:9093"])?
    .tls(TlsConfig::system()?)
    .sasl(Sasl::scram_sha512("billing", &password));
```

| Listener | Settings |
|---|---|
| `PLAINTEXT` | none |
| `SSL` | `tls` |
| `SASL_SSL` | `tls` and `sasl` |
| `SASL_PLAINTEXT` | `sasl`; use SCRAM, never `Sasl::plain`, without TLS |

`Sasl::plain`, `Sasl::scram_sha256` and `Sasl::scram_sha512` are the mechanisms. SCRAM checks the server's signature as well, so a broker that does not know the password cannot pretend it does. OAUTHBEARER and Kerberos (GSSAPI) are not supported.

## Testing against real servers

Each crate's live tests have a TLS case that runs when its variables are set:

```console
$ PG_TLS_URL='postgres://tlsu:pw@localhost:5432/postgres?sslmode=verify-full&sslrootcert=ca.pem' \
    cargo test -p kakarot-postgres --features tls
$ NATS_TLS_URL=tls://localhost:4223 NATS_TLS_CA=ca.pem NATS_NKEY_SEED=SU... \
    cargo test -p kakarot-nats --features tls,nkeys
$ KAFKA_SECURE=localhost:9094,localhost:9095,localhost:9096 KAFKA_TLS_CA=ca.pem \
    cargo test -p kakarot-kafka --features tls
```

The comments on those tests say what the server must be set up with: a role admitted only over TLS, a user with that nkey, the `SSL`, `SASL_SSL` and `SASL_PLAINTEXT` listeners and the users they authenticate.
