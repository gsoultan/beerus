//! The broker over a fake [`Api`]: no network, no credentials.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Consumer, Handler, Message, Publisher};
use kakarot::testkit::{eventually, Serving};
use kakarot::{BoxFuture, Code, Ctx, Error, Result, Server};
use kakarot_sqs::{Api, Broker, Credentials};
use kinetio_http::json::Value;

/// One queue in memory: messages wait until received, a received one is
/// gone until hidden again, and every action is recorded.
#[derive(Clone, Default)]
struct Fake {
    waiting: Rc<RefCell<Vec<Value>>>,
    actions: Rc<RefCell<Vec<String>>>,
    next: Rc<RefCell<u64>>,
}

impl Api for Fake {
    fn call<'a>(&'a self, queue_url: &'a str, action: &'a str, request: &'a Value) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            self.actions.borrow_mut().push(action.to_owned());
            if queue_url.ends_with("/missing") {
                return Err(Error::new(Code::NOT_FOUND, "sqs: no such queue"));
            }
            let get = |k: &str| request.get(k).cloned().unwrap_or(Value::Null);
            match action {
                "SendMessage" => {
                    *self.next.borrow_mut() += 1;
                    let n = *self.next.borrow();
                    let msg = Value::Object(
                        [
                            ("MessageId".to_owned(), Value::String(format!("m{n}"))),
                            ("ReceiptHandle".to_owned(), Value::String(format!("r{n}"))),
                            ("Body".to_owned(), get("MessageBody")),
                            ("MessageAttributes".to_owned(), get("MessageAttributes")),
                            ("Attributes".to_owned(), Value::Object([("ApproximateReceiveCount".to_owned(), Value::String("1".into()))].into_iter().collect())),
                        ]
                        .into_iter()
                        .collect(),
                    );
                    self.waiting.borrow_mut().push(msg);
                    Ok(Value::Null)
                }
                "ReceiveMessage" => {
                    let batch: Vec<Value> = self.waiting.borrow_mut().drain(..).collect();
                    if batch.is_empty() {
                        kinetio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Ok(Value::Object([("Messages".to_owned(), Value::Array(batch))].into_iter().collect()))
                }
                _ => Ok(Value::Null),
            }
        })
    }
}

#[test]
fn publishes_and_consumes_through_an_api() {
    kinetio::block_on(async {
        let fake = Fake::default();
        let creds = Credentials { access_key: String::new(), secret_key: String::new(), session_token: None };
        let broker = Broker::new(creds).queue("orders", "https://sqs.test/1/orders").queue("lost", "https://sqs.test/1/missing").api(fake.clone());
        let seen: Rc<RefCell<Vec<Message>>> = Rc::default();
        let sink = seen.clone();
        let consumer = Consumer::new("billing", broker.clone());
        consumer.handle_raw(
            "orders",
            Handler::new(async move |_ctx: Ctx, m: Message| {
                sink.borrow_mut().push(m.clone());
                if m.payload == b"fail" {
                    return Err(Error::new(Code::UNAVAILABLE, "later"));
                }
                Ok(())
            }),
        );
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer)];
        let serving = Serving::start(servers);
        let m = |id: &str, body: &[u8]| Message { id: id.into(), topic: "orders".into(), key: "k".into(), payload: body.to_vec(), ..Message::default() };
        broker.publish(Ctx::background(), m("a", b"ok")).await.unwrap();
        broker.publish(Ctx::background(), m("b", &[0xff, 0x00])).await.unwrap();
        broker.publish(Ctx::background(), m("c", b"fail")).await.unwrap();
        eventually(Duration::from_secs(5), "three handled", || seen.borrow().len() == 3).await;
        serving.stop().await;
        let seen = seen.borrow().clone();
        assert_eq!((seen[0].id.as_str(), seen[0].key.as_str()), ("a", "k"));
        // Binary payloads travel base64 and arrive as sent.
        assert_eq!(seen[1].payload, vec![0xff, 0x00]);
        let actions = fake.actions.borrow().clone();
        assert_eq!(actions.iter().filter(|a| *a == "DeleteMessage").count(), 2, "{actions:?}");
        assert_eq!(actions.iter().filter(|a| *a == "ChangeMessageVisibility").count(), 1, "{actions:?}");
        // The api's errors come back as they are.
        let e = broker.publish(Ctx::background(), Message { topic: "lost".into(), ..Message::default() }).await.unwrap_err();
        assert!(e.is(Code::NOT_FOUND));
    });
}
