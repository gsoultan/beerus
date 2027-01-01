use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use super::*;
use crate::app::Server;
use crate::endpoint::Endpoint;

const PLACED: Topic<String> = Topic::new("order.placed");

#[test]
fn topic_round_trip() {
    let m = PLACED.encode("k", &"hello".to_owned());
    assert_eq!(m.payload, br#""hello""#);
    assert_eq!(PLACED.decode(&m).unwrap(), "hello");
    let other: Topic<String> = Topic::new("other");
    assert!(other.decode(&m).unwrap_err().is(Code::INVALID));
}

#[test]
fn consumer_delivers_retries_and_dead_letters() {
    kinetio::block_on(async {
        let broker = Memory::new();
        assert!(broker.publish(Ctx::background(), PLACED.encode("k", &"x".into())).await.unwrap_err().is(Code::UNAVAILABLE));

        let seen = Rc::new(RefCell::new(Vec::new()));
        let dead = Rc::new(Cell::new(0));
        let d = dead.clone();
        let c = Rc::new(Consumer::new("billing", broker.clone()).dead_letter(move |_, _, _| d.set(d.get() + 1)));
        let s = seen.clone();
        c.handle(
            PLACED,
            "Charge",
            Endpoint::new(async move |_ctx: Ctx, p: String| {
                s.borrow_mut().push(p.clone());
                match p.as_str() {
                    "flaky" => Err(Error::new(Code::UNAVAILABLE, "try later")),
                    "bad" => Err(Error::new(Code::INVALID, "never")),
                    _ => Ok(()),
                }
            }),
        );
        let srv = c.clone();
        let task = kinetio::spawn(async move { srv.serve(Ctx::background()).await });
        while broker.subscribers("order.placed") == 0 {
            kinetio::time::sleep(Duration::from_millis(1)).await;
        }
        let pub_ = |p: &str| broker.publish(Ctx::background(), PLACED.encode("k", &p.to_owned()));
        pub_("ok").await.unwrap();
        assert!(pub_("flaky").await.unwrap_err().is(Code::UNAVAILABLE));
        pub_("bad").await.unwrap();
        broker.publish(Ctx::background(), Message { topic: "order.placed".into(), payload: b"{".to_vec(), ..Message::default() }).await.unwrap();
        assert_eq!(dead.get(), 2);
        assert_eq!(*seen.borrow(), ["ok", "flaky", "bad"]);

        c.shutdown(Ctx::background().with_timeout(Duration::from_secs(1))).await.unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(broker.subscribers("order.placed"), 0);
    });
}
