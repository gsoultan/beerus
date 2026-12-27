//! Against a real cluster; skipped unless `KAFKA_BROKERS` is set.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Consumer, Handler, Message, Publisher};
use kakarot::testkit::{eventually, Serving};
use kakarot::{Code, Ctx, Error, Server};
use kakarot_kafka::{Broker, ERROR_HEADER};

type Seen = Rc<RefCell<Vec<Message>>>;

fn consumer(broker: &Broker, topic: &str, seen: &Seen) -> Rc<dyn Server> {
    let c = Consumer::new("billing", broker.clone());
    let sink = seen.clone();
    c.handle_raw(
        topic,
        Handler::new(async move |_ctx: Ctx, m: Message| {
            sink.borrow_mut().push(m.clone());
            match m.payload.as_slice() {
                b"fail-once" if m.attempts == 0 => Err(Error::new(Code::UNAVAILABLE, "try again")),
                b"poison" => Err(Error::new(Code::INTERNAL, "cannot handle")),
                _ => Ok(()),
            }
        }),
    );
    Rc::new(c)
}

#[test]
fn produces_consumes_retries_and_dead_letters() {
    let Some(seeds) = std::env::var("KAFKA_BROKERS").ok().filter(|v| !v.is_empty()) else { return };
    kinetio::block_on(async move {
        let seeds: Vec<&str> = seeds.split(',').collect();
        let topic = format!("kt-{}", kakarot::encoding::random_u64() % 1_000_000);
        let group = format!("g-{topic}");
        let broker = Broker::new(&seeds).unwrap().group(&group).backoff(Duration::from_millis(20)).max_deliver(3).dead_letter(".dead");
        let ctx = Ctx::background();
        let msg = |id: &str, key: &str, body: &str| Message {
            id: id.into(),
            topic: topic.clone(),
            key: key.into(),
            payload: body.as_bytes().to_vec(),
            headers: [("traceparent".to_owned(), "00-1-2-01".to_owned())].into(),
            attempts: 0,
        };
        // One key, so one partition, so this order.
        broker.publish(ctx.clone(), msg("a", "k", "one")).await.unwrap();
        broker.publish(ctx.clone(), msg("b", "k", "fail-once")).await.unwrap();
        broker.publish(ctx.clone(), msg("c", "k", "poison")).await.unwrap();
        broker.publish(ctx.clone(), msg("d", "k", "after")).await.unwrap();

        let seen: Seen = Rc::default();
        let serving = Serving::start(vec![consumer(&broker, &topic, &seen)]);
        eventually(Duration::from_secs(30), "all handled", || seen.borrow().iter().any(|m| m.id == "d")).await;
        serving.stop().await;
        let ids: Vec<(String, i32)> = seen.borrow().iter().map(|m| (m.id.clone(), m.attempts)).collect();
        assert_eq!(
            ids,
            [("a", 0), ("b", 0), ("b", 1), ("c", 0), ("c", 1), ("c", 2), ("d", 0)].map(|(i, a)| (i.to_owned(), a)).to_vec(),
        );
        let first = seen.borrow()[0].clone();
        assert_eq!((first.key.as_str(), first.headers.get("traceparent").map(String::as_str)), ("k", Some("00-1-2-01")));

        // Offsets were committed: a restart in the same group sees only new
        // messages.
        broker.publish(ctx.clone(), msg("e", "k", "later")).await.unwrap();
        let again: Seen = Rc::default();
        let serving = Serving::start(vec![consumer(&broker, &topic, &again)]);
        eventually(Duration::from_secs(30), "new message handled", || !again.borrow().is_empty()).await;
        kinetio::time::sleep(Duration::from_millis(300)).await;
        serving.stop().await;
        assert_eq!(again.borrow().iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["e"]);

        // The poison message was parked with its error.
        let dead_seen: Seen = Rc::default();
        let dead = Broker::new(&seeds).unwrap().group(&format!("{group}-dlq"));
        let serving = Serving::start(vec![consumer(&dead, &format!("{topic}.dead"), &dead_seen)]);
        eventually(Duration::from_secs(30), "dead letter read", || !dead_seen.borrow().is_empty()).await;
        serving.stop().await;
        let d = &dead_seen.borrow()[0];
        assert_eq!((d.id.as_str(), d.payload.as_slice()), ("c", b"poison".as_slice()));
        assert_eq!(d.headers.get(ERROR_HEADER).map(String::as_str), Some("internal: cannot handle"));
    });
}
