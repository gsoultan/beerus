//! Against an SQS endpoint; skipped unless `SQS_QUEUE_URL` (a standard
//! queue) is set. `SQS_FIFO_URL` adds a FIFO queue. ElasticMQ works.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Consumer, Handler, Message, Publisher};
use kakarot::testkit::{eventually, Serving};
use kakarot::{Code, Ctx, Error, Server};
use kakarot_sqs::{Broker, Credentials};

fn creds() -> Credentials {
    Credentials::from_env().unwrap_or(Credentials { access_key: "x".into(), secret_key: "x".into(), session_token: None })
}

#[test]
fn publishes_and_consumes() {
    let Some(url) = std::env::var("SQS_QUEUE_URL").ok().filter(|v| !v.is_empty()) else { return };
    let fifo = std::env::var("SQS_FIFO_URL").ok().filter(|v| !v.is_empty());
    kinetio::block_on(async move {
        let mut broker = Broker::new(creds()).region("us-east-1").queue("order.placed", &url).backoff(Duration::from_secs(1)).wait(Duration::from_secs(1));
        if let Some(f) = &fifo {
            broker = broker.queue("order.fifo", f);
        }
        let ctx = Ctx::background();
        let m = |topic: &str, id: &str, payload: &[u8]| Message {
            id: id.into(),
            topic: topic.into(),
            key: "k".into(),
            payload: payload.to_vec(),
            headers: [("traceparent".to_owned(), "00-1-2-01".to_owned())].into(),
            attempts: 0,
        };
        broker.publish(ctx.clone(), m("order.placed", "a", b"{\"n\":1}")).await.unwrap();
        // Bytes SQS would refuse as text arrive as sent.
        broker.publish(ctx.clone(), m("order.placed", "b", &[0, 1, 2, 255])).await.unwrap();
        broker.publish(ctx.clone(), m("order.placed", "c", b"fail-once")).await.unwrap();
        if fifo.is_some() {
            broker.publish(ctx.clone(), m("order.fifo", "f", b"x")).await.unwrap();
            broker.publish(ctx.clone(), m("order.fifo", "f", b"x")).await.unwrap(); // deduplicated
        }
        let e = broker.publish(ctx.clone(), m("unknown", "z", b"x")).await.unwrap_err();
        assert!(e.is(Code::INVALID));

        let seen: Rc<RefCell<Vec<Message>>> = Rc::default();
        let consumer = Consumer::new("billing", broker.clone());
        let mut topics = vec!["order.placed"];
        if fifo.is_some() {
            topics.push("order.fifo");
        }
        for t in &topics {
            let sink = seen.clone();
            consumer.handle_raw(
                t,
                Handler::new(async move |_ctx: Ctx, m: Message| {
                    sink.borrow_mut().push(m.clone());
                    if m.payload == b"fail-once" && m.attempts == 0 {
                        return Err(Error::new(Code::UNAVAILABLE, "try again"));
                    }
                    Ok(())
                }),
            );
        }
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer)];
        let serving = Serving::start(servers);
        let want = if fifo.is_some() { 5 } else { 4 };
        eventually(Duration::from_secs(20), "messages handled", || seen.borrow().len() >= want).await;
        kinetio::time::sleep(Duration::from_millis(1500)).await;
        serving.stop().await;
        let seen = seen.borrow();
        assert_eq!(seen.len(), want, "{seen:?}");
        let by = |id: &str| seen.iter().filter(|m| m.id == id).cloned().collect::<Vec<_>>();
        assert_eq!(by("a")[0].payload, b"{\"n\":1}");
        assert_eq!(by("a")[0].headers.get("traceparent").map(String::as_str), Some("00-1-2-01"));
        assert_eq!(by("a")[0].key, "k");
        assert_eq!(by("b")[0].payload, [0, 1, 2, 255]);
        assert_eq!(by("c").iter().map(|m| m.attempts).collect::<Vec<_>>(), [0, 1]);
        if fifo.is_some() {
            assert_eq!(by("f").len(), 1);
        }
    });
}
