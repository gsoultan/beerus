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

/// `KAFKA_SECURE` is `ssl,sasl_ssl,sasl_plaintext` listeners of one cluster
/// (`host:port` each), with certificates from the CA in `KAFKA_TLS_CA`, a
/// PLAIN user `plainu`/`plainpw` and a SCRAM user `scramu`/`scrampw`.
#[cfg(feature = "tls")]
#[test]
fn tls_and_sasl() {
    use kakarot_kafka::Sasl;
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let (Some(listeners), Some(ca)) = (var("KAFKA_SECURE"), var("KAFKA_TLS_CA")) else { return };
    let [ssl, sasl_ssl, sasl_plain] = listeners.split(',').collect::<Vec<_>>()[..] else { panic!("KAFKA_SECURE needs three listeners") };
    let roots = kakarot::net::TlsConfig::with_roots_pem(&std::fs::read_to_string(ca).unwrap()).unwrap();
    kinetio::block_on(async move {
        let brokers = [
            ("tls", Broker::new(&[ssl]).unwrap().tls(roots.clone())),
            ("plain over tls", Broker::new(&[sasl_ssl]).unwrap().tls(roots.clone()).sasl(Sasl::plain("plainu", "plainpw"))),
            ("scram-256 over tls", Broker::new(&[sasl_ssl]).unwrap().tls(roots.clone()).sasl(Sasl::scram_sha256("scramu", "scrampw"))),
            ("scram-512", Broker::new(&[sasl_plain]).unwrap().sasl(Sasl::scram_sha512("scramu", "scrampw"))),
        ];
        for (what, broker) in brokers {
            let broker = broker.group(&format!("g{}", kakarot::encoding::random_u64() % 1_000_000));
            let topic = format!("kt-secure-{}", kakarot::encoding::random_u64() % 1_000_000);
            let seen: Seen = Rc::default();
            let serving = Serving::start(vec![consumer(&broker, &topic, &seen)]);
            let msg = Message { id: "1".into(), topic: topic.clone(), key: "k".into(), payload: what.as_bytes().to_vec(), ..Message::default() };
            // The topic may still be being created.
            let mut published = false;
            for _ in 0..20 {
                if broker.publish(Ctx::background(), msg.clone()).await.is_ok() {
                    published = true;
                    break;
                }
                kinetio::time::sleep(Duration::from_millis(250)).await;
            }
            assert!(published, "{what}: publish");
            eventually(Duration::from_secs(30), what, || !seen.borrow().is_empty()).await;
            serving.stop().await;
            let first = seen.borrow()[0].payload.clone();
            assert_eq!(first, what.as_bytes());
        }
        // A wrong password, a mechanism the listener lacks, and a server
        // whose certificate the system's roots do not trust.
        let topic = ["kt-secure-refused"];
        let wrong = Broker::new(&[sasl_plain]).unwrap().sasl(Sasl::scram_sha256("scramu", "nope"));
        let e = wrong.publish(Ctx::background(), Message { topic: topic[0].into(), ..Message::default() }).await.unwrap_err();
        assert_eq!(e.code, Code::UNAUTHORIZED, "{e}");
        let untrusted = Broker::new(&[ssl]).unwrap().tls(kakarot::net::TlsConfig::system().unwrap());
        let e = untrusted.publish(Ctx::background(), Message { topic: topic[0].into(), ..Message::default() }).await.unwrap_err();
        assert!(e.to_string().contains("certificate"), "{e}");
    });
}

/// `KAFKA_COMPRESSED` names topics another client wrote two records to,
/// compressed (the Java console producer with `--compression-codec gzip`,
/// `snappy` or `lz4`): each is read back. Batches this client compresses
/// with gzip are read back too.
#[test]
fn reads_compressed_batches() {
    let Some(brokers) = std::env::var("KAFKA_BROKERS").ok().filter(|v| !v.is_empty()) else { return };
    let topics: Vec<String> = std::env::var("KAFKA_COMPRESSED").unwrap_or_default().split(',').filter(|t| !t.is_empty()).map(str::to_owned).collect();
    kinetio::block_on(async move {
        let own = format!("kt-gzip-{}", kakarot::encoding::random_u64() % 1_000_000);
        let producer = Broker::new(&[&brokers]).unwrap().compression(kakarot_kafka::Compression::Gzip);
        for (i, body) in ["one", "two"].iter().enumerate() {
            let m = Message { id: i.to_string(), topic: own.clone(), key: "k".into(), payload: body.as_bytes().to_vec(), ..Message::default() };
            producer.publish(Ctx::background(), m).await.unwrap();
        }
        for topic in topics.iter().chain([&own]) {
            let broker = Broker::new(&[&brokers]).unwrap().group(&format!("zc{}", kakarot::encoding::random_u64() % 1_000_000));
            let seen: Seen = Rc::default();
            let serving = Serving::start(vec![consumer(&broker, topic, &seen)]);
            eventually(Duration::from_secs(20), topic, || seen.borrow().len() >= 2).await;
            serving.stop().await;
            let got: Vec<String> = seen.borrow().iter().map(|m| String::from_utf8(m.payload.clone()).unwrap()).collect();
            assert_eq!(got.len(), 2, "{topic}: {got:?}");
            assert!(got.iter().all(|v| v.ends_with("one") || v.ends_with("two")), "{topic}: {got:?}");
        }
    });
}
