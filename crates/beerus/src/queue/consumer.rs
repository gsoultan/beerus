use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;

use kinetio::JoinSet;
use kinetio_http::json::FromJson;

use super::{Handler, Message, Subscriber, Topic};
use crate::app::{Lifecycle, Server};
use crate::ctx::Ctx;
use crate::endpoint::{wrap, BoxFuture, Endpoint, Middleware, Op};
use crate::error::{Code, Error, Result};
use crate::log::Logger;

type Retryable = Rc<dyn Fn(&Error) -> bool>;
type DeadLetter = Rc<dyn Fn(&Ctx, &Message, &Error)>;
type Extract = Rc<dyn Fn(Ctx, &BTreeMap<String, String>) -> Ctx>;

#[derive(Clone)]
struct Config {
    service: Rc<str>,
    mws: Vec<Middleware>,
    logger: Logger,
    retryable: Option<Retryable>,
    dead_letter: Option<DeadLetter>,
    extract: Option<Extract>,
}

impl Config {
    fn retryable(&self, e: &Error) -> bool {
        match &self.retryable {
            Some(f) => f(e),
            None => !matches!(e.code, Code::INVALID | Code::NOT_FOUND | Code::UNAUTHORIZED | Code::FORBIDDEN),
        }
    }

    fn dead_letter(&self, ctx: &Ctx, m: &Message, e: &Error) {
        match &self.dead_letter {
            Some(f) => f(ctx, m, e),
            None => self.logger.error("message dropped", &[("topic", &m.topic), ("id", &m.id), ("key", &m.key), ("err", e)]),
        }
    }
}

/// Binds topics to endpoints. It is a [`Server`]: add it to an
/// [`App`](crate::App) and it runs and stops with the application.
pub struct Consumer {
    source: Rc<dyn Subscriber>,
    cfg: Rc<Config>,
    subs: RefCell<Vec<(String, Handler)>>,
    life: Lifecycle,
}

impl fmt::Debug for Consumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer").field("service", &self.cfg.service).field("topics", &self.subs.borrow().len()).finish_non_exhaustive()
    }
}

impl Consumer {
    /// A consumer for the `service` bounded context, reading from `source`.
    pub fn new(service: &str, source: impl Subscriber + 'static) -> Consumer {
        Consumer {
            source: Rc::new(source),
            cfg: Rc::new(Config { service: service.into(), mws: Vec::new(), logger: Logger::default(), retryable: None, dead_letter: None, extract: None }),
            subs: RefCell::new(Vec::new()),
            life: Lifecycle::new(),
        }
    }

    fn cfg(&mut self) -> &mut Config {
        Rc::make_mut(&mut self.cfg)
    }

    /// Middleware shared by every handler bound afterwards.
    #[must_use]
    pub fn middleware(mut self, mws: &[Middleware]) -> Consumer {
        self.cfg().mws.extend_from_slice(mws);
        self
    }

    /// Where dropped messages are logged.
    #[must_use]
    pub fn logger(mut self, logger: Logger) -> Consumer {
        self.cfg().logger = logger;
        self
    }

    /// Decide whether a failed message is redelivered. The default
    /// redelivers everything except errors a retry cannot fix:
    /// invalid, not found, unauthorized and forbidden.
    #[must_use]
    pub fn retryable(mut self, f: impl Fn(&Error) -> bool + 'static) -> Consumer {
        self.cfg().retryable = Some(Rc::new(f));
        self
    }

    /// Receive messages that will not be retried: undecodable payloads
    /// and non-retryable errors. The default logs them.
    #[must_use]
    pub fn dead_letter(mut self, f: impl Fn(&Ctx, &Message, &Error) + 'static) -> Consumer {
        self.cfg().dead_letter = Some(Rc::new(f));
        self
    }

    /// Build the handler's context from a message's headers, for example
    /// to continue the publisher's trace.
    #[must_use]
    pub fn extract(mut self, f: impl Fn(Ctx, &BTreeMap<String, String>) -> Ctx + 'static) -> Consumer {
        self.cfg().extract = Some(Rc::new(f));
        self
    }

    /// Bind `topic` to an endpoint; `name` is the operation name
    /// middleware sees. Call it before the consumer serves.
    pub fn handle<T, Resp>(&self, topic: Topic<T>, name: &str, e: Endpoint<T, Resp>)
    where
        T: FromJson + Clone + 'static,
        Resp: 'static,
    {
        self.handle_with(topic, name, e, &[]);
    }

    /// [`Consumer::handle`] with extra middleware for this handler only.
    pub fn handle_with<T, Resp>(&self, topic: Topic<T>, name: &str, e: Endpoint<T, Resp>, mws: &[Middleware])
    where
        T: FromJson + Clone + 'static,
        Resp: 'static,
    {
        let op = Op::new(&self.cfg.service, name).on("queue");
        let mut all = self.cfg.mws.clone();
        all.extend_from_slice(mws);
        let e = wrap(op, e, &all);
        let cfg = self.cfg.clone();
        let h = Handler::new(async move |ctx: Ctx, m: Message| {
            let ctx = match &cfg.extract {
                Some(f) => f(ctx, &m.headers),
                None => ctx,
            };
            let input = match topic.decode(&m) {
                Ok(input) => input,
                Err(err) => {
                    // Redelivery cannot fix a payload that does not decode.
                    cfg.dead_letter(&ctx, &m, &err);
                    return Ok(());
                }
            };
            match e.call(ctx.clone(), input).await {
                Ok(_) => Ok(()),
                Err(err) if cfg.retryable(&err) => Err(err),
                Err(err) => {
                    cfg.dead_letter(&ctx, &m, &err);
                    Ok(())
                }
            }
        });
        self.subs.borrow_mut().push((topic.name().to_owned(), h));
    }

    /// Bind a raw handler to a topic name.
    pub fn handle_raw(&self, topic: &str, h: Handler) {
        self.subs.borrow_mut().push((topic.to_owned(), h));
    }
}

impl Server for Consumer {
    fn serve(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.life.is_stopped() {
                return Ok(());
            }
            let _running = self.life.start();
            let (ctx, cancel) = ctx.without_cancel().with_cancel();
            let failed: Rc<RefCell<Option<Error>>> = Rc::default();
            let mut set = JoinSet::new();
            for (topic, h) in self.subs.borrow().iter().cloned() {
                let (source, ctx, failed) = (self.source.clone(), ctx.clone(), failed.clone());
                let stop = ctx.clone();
                let cancel = cancel.clone();
                set.spawn(async move {
                    if let Err(e) = source.subscribe(ctx, topic, h).await {
                        if !stop.is_cancelled() {
                            failed.borrow_mut().get_or_insert(e);
                            // One broken subscription stops the consumer.
                            cancel.cancel();
                        }
                    }
                });
            }
            let mut all = std::pin::pin!(async {
                while set.join_next().await.is_some() {}
            });
            let stopped = std::pin::pin!(self.life.stopped());
            if let kinetio::future::Either::Right(()) = kinetio::future::select(all.as_mut(), stopped).await {
                cancel.cancel();
                all.await;
            }
            cancel.cancel();
            failed.take().map_or(Ok(()), Err)
        })
    }

    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { self.life.stop_and_wait(&ctx).await })
    }

    fn name(&self) -> String {
        format!("consumer {}", self.cfg.service)
    }
}
