//! Against a real server with JetStream; skipped unless `NATS_URL` is set.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Consumer, Handler, Message, Publisher};
use kakarot::testkit::{eventually, Serving};
use kakarot::{Code, Ctx, Error, Server};
use kakarot_nats::Broker;

#[test]
fn publishes_and_consumes_with_redelivery() {
    let Some(url) = std::env::var("NATS_URL").ok().filter(|v| !v.is_empty()) else { return };
    kinetio::block_on(async move {
        let stream = format!("KT{}", kakarot::encoding::random_u64() % 1_000_000);
        let broker = Broker::new(&url, &stream)
            .unwrap()
            .subjects(&[&format!("{stream}.>")])
            .group("billing")
            .backoff(Duration::from_millis(50));
        let topic = format!("{stream}.order.placed");
        let ctx = Ctx::background();
        let m = |id: &str, body: &str| Message {
            id: id.into(),
            topic: topic.clone(),
            key: format!("key-{id}"),
            payload: body.as_bytes().to_vec(),
            headers: [("traceparent".to_owned(), "00-1-2-01".to_owned())].into(),
            attempts: 0,
        };
        broker.publish(ctx.clone(), m("a", "one")).await.unwrap();
        broker.publish(ctx.clone(), m("b", "fail-once")).await.unwrap();
        // A duplicate id is dropped by JetStream.
        broker.publish(ctx.clone(), m("a", "one")).await.unwrap();

        let got: Rc<RefCell<Vec<Message>>> = Rc::default();
        let sink = got.clone();
        let consumer = Consumer::new("billing", broker.clone());
        consumer.handle_raw(
            &topic,
            Handler::new(async move |_ctx: Ctx, m: Message| {
                sink.borrow_mut().push(m.clone());
                if m.payload == b"fail-once" && m.attempts == 0 {
                    return Err(Error::new(Code::UNAVAILABLE, "try again"));
                }
                Ok(())
            }),
        );
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer)];
        let serving = Serving::start(servers);
        eventually(Duration::from_secs(10), "messages handled", || got.borrow().len() >= 3).await;
        kinetio::time::sleep(Duration::from_millis(200)).await;
        serving.stop().await;
        let got = got.borrow().clone();
        assert_eq!(got.len(), 3, "{got:?}");
        assert_eq!((got[0].id.as_str(), got[0].key.as_str()), ("a", "key-a"));
        assert_eq!(got[0].headers.get("traceparent").map(String::as_str), Some("00-1-2-01"));
        assert_eq!((got[1].id.as_str(), got[1].attempts), ("b", 0));
        assert_eq!((got[2].id.as_str(), got[2].attempts), ("b", 1));

        // Closing is safe, and a stream name with a dot is refused.
        let c = broker.conn().await.unwrap();
        c.close().await;
        assert!(Broker::new(&url, "x.y").is_err());
    });
}

/// `NATS_TLS_URL` (`tls://localhost:port`) is a server that requires TLS,
/// with a certificate from the CA in `NATS_TLS_CA` and a user whose nkey
/// seed is `NATS_NKEY_SEED`.
#[cfg(all(feature = "tls", feature = "nkeys"))]
#[test]
fn tls_and_nkeys() {
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let (Some(url), Some(ca), Some(seed)) = (var("NATS_TLS_URL"), var("NATS_TLS_CA"), var("NATS_NKEY_SEED")) else { return };
    let roots = kakarot::net::TlsConfig::with_roots_pem(&std::fs::read_to_string(ca).unwrap()).unwrap();
    kinetio::block_on(async move {
        let stream = format!("KTLS{}", kakarot::encoding::random_u64() % 1_000_000);
        let broker = Broker::new(&url, &stream).unwrap().subjects(&[&format!("{stream}.>")]).group("tls").tls(roots.clone()).nkey(&seed).unwrap();
        let topic = format!("{stream}.ping");
        let got: Rc<RefCell<Vec<String>>> = Rc::default();
        let sink = got.clone();
        let consumer = Consumer::new("tls", broker.clone());
        consumer.handle_raw(
            &topic,
            Handler::new(async move |_ctx: Ctx, m: Message| {
                sink.borrow_mut().push(String::from_utf8(m.payload).unwrap());
                Ok(())
            }),
        );
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer)];
        let serving = Serving::start(servers);
        let msg = Message { id: "1".into(), topic: topic.clone(), payload: b"over tls".to_vec(), ..Message::default() };
        broker.publish(Ctx::background(), msg).await.unwrap();
        eventually(Duration::from_secs(10), "message over TLS", || got.borrow().len() == 1).await;
        let first = got.borrow()[0].clone();
        assert_eq!(first, "over tls");
        serving.stop().await;

        // Another key is refused; so is a server whose certificate the
        // system's roots do not trust.
        let other = kakarot_nats::KeyPair::generate().unwrap().seed();
        let b = Broker::new(&url, &stream).unwrap().tls(roots.clone()).nkey(&other).unwrap();
        assert_eq!(b.conn().await.unwrap_err().code, Code::UNAUTHORIZED);
        let b = Broker::new(&url, &stream).unwrap();
        assert!(b.conn().await.unwrap_err().to_string().contains("certificate"));
        // User and password work over TLS too.
        let with_user = url.replacen("tls://", "tls://app:pw@", 1);
        let b = Broker::new(&with_user, &stream).unwrap().tls(roots);
        b.conn().await.unwrap();
    });
}
