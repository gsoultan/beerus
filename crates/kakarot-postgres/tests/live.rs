//! Against a real server; skipped unless `DATABASE_URL` is set.
//! `PG_MD5_URL` and `PG_CLEAR_URL` additionally test those methods.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kakarot_postgres::{Config, Executor, Kind, Options, Pool};

fn url(var: &str) -> Option<String> {
    std::env::var(var).ok().filter(|v| !v.is_empty())
}

#[test]
fn queries_and_types() {
    let Some(u) = url("DATABASE_URL") else { return };
    kinetio::block_on(async move {
        let pool = Pool::connect(&u).unwrap();
        pool.batch("DROP TABLE IF EXISTS kp_t; CREATE TABLE kp_t (id serial primary key, name text unique, n int8, f float8, ok bool, b bytea, at timestamptz, note text)").await.unwrap();
        let at = UNIX_EPOCH + Duration::new(1_700_000_000, 5_000);
        let n = pool
            .execute(
                "INSERT INTO kp_t (name, n, f, ok, b, at, note) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[&"a'; drop table kp_t; --", &7i64, &1.5f64, &true, &vec![0u8, 1, 255], &at, &None::<String>],
            )
            .await
            .unwrap();
        assert_eq!(n, 1);
        let r = pool.query_one("SELECT name, n, f, ok, b, at, note FROM kp_t", &[]).await.unwrap();
        assert_eq!(r.get::<String>("name").unwrap(), "a'; drop table kp_t; --");
        assert_eq!(r.get::<i64>(1).unwrap(), 7);
        assert_eq!(r.get::<f64>("f").unwrap(), 1.5);
        assert!(r.get::<bool>("ok").unwrap());
        assert_eq!(r.get::<Vec<u8>>("b").unwrap(), [0, 1, 255]);
        assert_eq!(r.get::<SystemTime>("at").unwrap(), at);
        assert_eq!(r.get::<Option<String>>("note").unwrap(), None);
        assert!(r.get::<String>("note").is_err());

        // A unique violation is classified by SQLSTATE, and the connection
        // stays usable.
        let e = pool.execute("INSERT INTO kp_t (name) VALUES ($1)", &[&"a'; drop table kp_t; --"]).await.unwrap_err();
        assert_eq!(e.kind, Kind::Db);
        assert!(e.is("23505"), "{e}");
        assert_eq!(e.constraint, "kp_t_name_key");
        assert!(pool.query_opt("SELECT 1 WHERE false", &[]).await.unwrap().is_none());
        assert_eq!(pool.query_one("SELECT 1 WHERE false", &[]).await.unwrap_err().kind, Kind::NoRows);

        // A connection left inside a transaction is not reused.
        {
            let c = pool.acquire().await.unwrap();
            c.batch("BEGIN").await.unwrap();
            assert_eq!(c.tx_status(), b'T');
        }
        let c = pool.acquire().await.unwrap();
        assert_eq!(c.tx_status(), b'I');
        drop(c);

        // Many queries over a small pool.
        let small = Pool::new(Config::parse(&u).unwrap(), Options { max_conns: 2, ..Options::default() });
        let mut set = kinetio::JoinSet::new();
        for i in 0..20i64 {
            let p = small.clone();
            set.spawn(async move { p.query_one("SELECT $1::int8 * 2, pg_sleep(0.01)", &[&i]).await.unwrap().get::<i64>(0).unwrap() });
        }
        let mut sum = 0;
        while let Some(v) = set.join_next().await {
            sum += v.unwrap();
        }
        assert_eq!(sum, 380);
        assert!(small.open() <= 2);

        // A call cut short breaks its connection, which the pool then drops.
        {
            let c = small.acquire().await.unwrap();
            let r = kinetio::time::timeout(Duration::from_millis(50), c.run("SELECT pg_sleep(5)", &[])).await;
            assert!(r.is_err());
            assert!(c.is_broken());
        }
        assert_eq!(small.query_one("SELECT 3", &[]).await.unwrap().get::<i32>(0).unwrap(), 3);
        small.close().await;
        small.close().await;
        pool.batch("DROP TABLE kp_t").await.unwrap();
    });
}

#[test]
fn authentication_methods() {
    let urls: Vec<String> = ["PG_SCRAM_URL", "PG_MD5_URL", "PG_CLEAR_URL"].iter().filter_map(|v| url(v)).collect();
    kinetio::block_on(async move {
        for u in urls {
            let pool = Pool::connect(&u).unwrap();
            assert_eq!(pool.query_one("SELECT current_user", &[]).await.unwrap().get::<String>(0).unwrap(), Config::parse(&u).unwrap().user);
            let mut bad = Config::parse(&u).unwrap();
            bad.password = "wrong".into();
            let e = kakarot_postgres::Conn::connect(&bad).await.unwrap_err();
            assert_eq!(e.kind, Kind::Auth, "{e}");
        }
    });
}

/// `PG_TLS_URL` names a role the server admits only over TLS, with
/// `sslrootcert` pointing at the CA that signed the server's certificate.
#[cfg(feature = "tls")]
#[test]
fn tls() {
    use kakarot_postgres::SslMode;
    let Some(u) = url("PG_TLS_URL") else { return };
    kinetio::block_on(async move {
        let cfg = Config::parse(&u).unwrap();
        let ssl = "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()";
        let c = kakarot_postgres::Conn::connect(&cfg).await.unwrap();
        assert!(c.query_one(ssl, &[]).await.unwrap().get::<bool>(0).unwrap());
        // require encrypts without the roots; prefer does when it can.
        for mode in [SslMode::Require, SslMode::Prefer] {
            let cfg = Config { ssl_mode: mode, ssl_root_cert: None, ..cfg.clone() };
            let c = kakarot_postgres::Conn::connect(&cfg).await.unwrap();
            assert!(c.query_one(ssl, &[]).await.unwrap().get::<bool>(0).unwrap(), "{mode:?}");
        }
        // The system roots do not trust the test CA.
        let untrusted = Config { ssl_mode: SslMode::VerifyFull, ssl_root_cert: None, ..cfg.clone() };
        let e = kakarot_postgres::Conn::connect(&untrusted).await.unwrap_err();
        assert!(e.to_string().contains("certificate"), "{e}");
        // A certificate for localhost does not name another host.
        // (the test certificate names localhost only).
        let wrong = Config { host: "127.0.0.1".into(), ..cfg.clone() };
        let e = kakarot_postgres::Conn::connect(&wrong).await.unwrap_err();
        assert!(e.to_string().contains("certificate"), "{e}");
        // pg_hba.conf turns the role away in plain text.
        let plain = Config { ssl_mode: SslMode::Disable, ..cfg.clone() };
        assert!(kakarot_postgres::Conn::connect(&plain).await.is_err());
    });
}
