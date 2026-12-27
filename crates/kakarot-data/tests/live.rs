//! Against a real server; skipped unless `DATABASE_URL` is set.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::middleware::IdempotencyStore;
use kakarot::queue::{Consumer, Handler, Memory, Message, Topic};
use kakarot::testkit::{eventually, Serving};
use kakarot::{within, Code, Ctx, Error, Server};
use kakarot_data::kakarot_postgres::{Executor, Pool};
use kakarot_data::{executor, idempotency, in_tx, outbox, DbResult, TxManager};

fn pool() -> Option<Pool> {
    let u = std::env::var("DATABASE_URL").ok().filter(|v| !v.is_empty())?;
    Some(Pool::connect(&u).unwrap())
}

#[test]
fn transactions_travel_in_the_context() {
    let Some(pool) = pool() else { return };
    kinetio::block_on(async move {
        pool.batch("DROP TABLE IF EXISTS kd_items; CREATE TABLE kd_items (name text PRIMARY KEY, n int CHECK (n >= 0))").await.unwrap();
        let tx = TxManager::new(pool.clone());
        let ctx = Ctx::background();
        let count = async || -> i64 { pool.query_one("SELECT count(*) FROM kd_items", &[]).await.unwrap().get(0).unwrap() };

        // Commit, with a nested call joining the outer transaction.
        within(&tx, ctx.clone(), async |ctx: Ctx| {
            assert!(in_tx(&ctx));
            executor(&ctx, &pool).execute("INSERT INTO kd_items VALUES ('a', 1)", &[]).await.map_db()?;
            within(&tx, ctx.clone(), async |ctx: Ctx| {
                executor(&ctx, &pool).execute("INSERT INTO kd_items VALUES ('b', 2)", &[]).await.map_db()
            })
            .await?;
            // Not yet visible outside.
            assert_eq!(count().await, 0);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(count().await, 2);

        // An error rolls everything back.
        let r: kakarot::Result<()> = within(&tx, ctx.clone(), async |ctx: Ctx| {
            executor(&ctx, &pool).execute("INSERT INTO kd_items VALUES ('c', 3)", &[]).await.map_db()?;
            Err(Error::new(Code::INVALID, "nope"))
        })
        .await;
        assert!(r.unwrap_err().is(Code::INVALID));
        assert_eq!(count().await, 2);

        // Errors are classified by SQLSTATE.
        let e = pool.execute("INSERT INTO kd_items VALUES ('a', 1)", &[]).await.map_db().unwrap_err();
        assert!(e.is(Code::CONFLICT), "{e}");
        let e = pool.execute("INSERT INTO kd_items VALUES ('z', -1)", &[]).await.map_db().unwrap_err();
        assert!(e.is(Code::INVALID), "{e}");
        let e = pool.query_one("SELECT 1 FROM kd_items WHERE name = 'none'", &[]).await.map_db().unwrap_err();
        assert!(e.is(Code::NOT_FOUND), "{e}");

        // A cancelled call rolls back too, and its connection is not reused
        // inside a transaction.
        let (cctx, cancel) = ctx.with_cancel();
        let r: kakarot::Result<()> = within(&tx, cctx, async |ctx: Ctx| {
            executor(&ctx, &pool).execute("INSERT INTO kd_items VALUES ('d', 4)", &[]).await.map_db()?;
            cancel.cancel();
            ctx.sleep(Duration::from_secs(5)).await?;
            Ok(())
        })
        .await;
        assert!(r.is_err());
        assert_eq!(count().await, 2);
        let c = pool.acquire().await.unwrap();
        assert_eq!(c.tx_status(), b'I');
        drop(c);
        pool.batch("DROP TABLE kd_items").await.unwrap();
    });
}

#[derive(Clone, Debug, PartialEq, kinetio_http::json::ToJson, kinetio_http::json::FromJson)]
struct Placed {
    id: String,
    total: i64,
}

const PLACED: Topic<Placed> = Topic::new("order.placed");

#[test]
fn outbox_relays_committed_events() {
    let Some(pool) = pool() else { return };
    kinetio::block_on(async move {
        pool.batch("DROP TABLE IF EXISTS outbox_events").await.unwrap();
        pool.batch(outbox::MIGRATION).await.unwrap();
        let tx = TxManager::new(pool.clone());
        let ctx = Ctx::background();

        let broker = Memory::new();
        let got: Rc<RefCell<Vec<(Placed, Message)>>> = Rc::default();
        let consumer = Consumer::new("billing", broker.clone());
        let sink = got.clone();
        consumer.handle_raw(
            PLACED.name(),
            Handler::new(async move |_ctx: Ctx, m: Message| {
                sink.borrow_mut().push((PLACED.decode(&m)?, m));
                Ok(())
            }),
        );
        let mut relay_cfg = outbox::Relay::new(pool.clone(), broker.clone());
        relay_cfg.interval = Duration::from_millis(20);
        let relay = Rc::new(relay_cfg);

        // A rolled-back event is never published.
        let _ = within(&tx, ctx.clone(), async |ctx: Ctx| {
            outbox::add(&ctx, &pool, PLACED, "o-0", &Placed { id: "o-0".into(), total: 1 }).await?;
            Err::<(), _>(Error::new(Code::INVALID, "rolled back"))
        })
        .await;
        let ctx = outbox::with_headers(&ctx, |_| [("traceparent".to_owned(), "00-abc-def-01".to_owned())].into());
        within(&tx, ctx.clone(), async |ctx: Ctx| {
            outbox::add(&ctx, &pool, PLACED, "o-1", &Placed { id: "o-1".into(), total: 42 }).await?;
            outbox::add(&ctx, &pool, PLACED, "o-2", &Placed { id: "o-2".into(), total: 7 }).await
        })
        .await
        .unwrap();

        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer), relay.clone()];
        let serving = Serving::start(servers);
        eventually(Duration::from_secs(5), "events delivered", || got.borrow().len() == 2).await;
        serving.stop().await;
        let got = got.borrow().clone();
        assert_eq!(got[0].0, Placed { id: "o-1".into(), total: 42 });
        assert_eq!(got[1].0.id, "o-2");
        assert_eq!(got[0].1.key, "o-1");
        assert_eq!(got[0].1.headers.get("traceparent").map(String::as_str), Some("00-abc-def-01"));
        assert_eq!(relay.published(), 2);
        let pending: i64 = pool.query_one("SELECT count(*) FROM outbox_events WHERE published_at IS NULL", &[]).await.unwrap().get(0).unwrap();
        assert_eq!(pending, 0);

        // Without a subscriber the publish fails; attempts are counted.
        let lonely = Memory::new();
        let r = outbox::Relay::new(pool.clone(), lonely);
        outbox::add(&Ctx::background(), &pool, PLACED, "o-3", &Placed { id: "o-3".into(), total: 0 }).await.unwrap();
        assert_eq!(r.run_once(&Ctx::background()).await.unwrap(), 0);
        let (attempts, err): (i32, String) = {
            let row = pool.query_one("SELECT attempts, last_error FROM outbox_events WHERE key = 'o-3'", &[]).await.unwrap();
            (row.get(0).unwrap(), row.get(1).unwrap())
        };
        assert_eq!(attempts, 1);
        assert!(!err.is_empty());
        pool.batch("DROP TABLE outbox_events").await.unwrap();
    });
}

#[test]
fn idempotency_store() {
    let Some(pool) = pool() else { return };
    kinetio::block_on(async move {
        pool.batch("DROP TABLE IF EXISTS idempotency_records").await.unwrap();
        pool.batch(idempotency::MIGRATION).await.unwrap();
        let store: idempotency::Store<Placed> = idempotency::Store::new(pool.clone());
        let ctx = Ctx::background();
        let resp = Placed { id: "o-9".into(), total: 9 };

        assert_eq!(store.begin(&ctx, "k1").await.unwrap(), None);
        // In flight: a second caller is told so.
        assert!(store.begin(&ctx, "k1").await.unwrap_err().is(Code::CONFLICT));
        store.finish(&ctx, "k1", Ok(&resp)).await.unwrap();
        assert_eq!(store.begin(&ctx, "k1").await.unwrap(), Some(resp.clone()));

        // A failed call releases the key.
        assert_eq!(store.begin(&ctx, "k2").await.unwrap(), None);
        store.finish(&ctx, "k2", Err(&Error::internal_msg("boom"))).await.unwrap();
        assert_eq!(store.begin(&ctx, "k2").await.unwrap(), None);

        // An abandoned claim can be taken over once its lock expires.
        let mut short: idempotency::Store<Placed> = idempotency::Store::new(pool.clone());
        short.lock = Duration::from_millis(1);
        assert_eq!(short.begin(&ctx, "k3").await.unwrap(), None);
        kinetio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(short.begin(&ctx, "k3").await.unwrap(), None);
        kinetio::time::sleep(Duration::from_millis(20)).await;
        assert!(short.purge().await.unwrap() >= 1);
        pool.batch("DROP TABLE idempotency_records").await.unwrap();
    });
}
