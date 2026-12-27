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
