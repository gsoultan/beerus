//! [`Job`]: work on a fixed interval, run as a [`Server`].

use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use kinetio::future::{select, Either};

use crate::app::{Lifecycle, Server};
use crate::ctx::Ctx;
use crate::endpoint::BoxFuture;
use crate::error::{Code, Error, Result};
use crate::log::Logger;

type RunFn = Rc<dyn Fn(Ctx) -> BoxFuture<'static, Result<()>>>;

/// Runs a function on a fixed interval. It is a [`Server`]: add it to an
/// [`App`](crate::App) and it starts and stops with the application.
///
/// ```
/// # use kakarot::{Ctx, Job};
/// # use std::time::Duration;
/// let expire = Job::new("expire-orders", Duration::from_secs(60), async |_ctx: Ctx| Ok(()));
/// ```
///
/// Runs never overlap: the next tick waits for the current run. A failed
/// run is logged and the job carries on.
pub struct Job {
    name: String,
    every: Duration,
    run: RunFn,
    logger: Logger,
    life: Lifecycle,
}

impl fmt::Debug for Job {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Job")
            .field("name", &self.name)
            .field("every", &self.every)
            .finish_non_exhaustive()
    }
}

impl Job {
    /// A job called `name` that runs `f` every `every`.
    pub fn new<F>(name: impl Into<String>, every: Duration, f: F) -> Job
    where
        F: AsyncFn(Ctx) -> Result<()> + 'static,
    {
        let f = Rc::new(f);
        Job {
            name: name.into(),
            every,
            run: Rc::new(move |ctx| {
                let f = f.clone();
                Box::pin(async move { f(ctx).await })
            }),
            logger: Logger::default(),
            life: Lifecycle::new(),
        }
    }

    /// Log through `logger`.
    #[must_use]
    pub fn logger(mut self, logger: Logger) -> Job {
        self.logger = logger;
        self
    }

    async fn serve_loop(&self, ctx: Ctx) -> Result<()> {
        if self.every.is_zero() {
            return Err(Error::new(Code::INTERNAL, format!("kakarot: Job {} needs a non-zero interval", self.name)));
        }
        let _running = self.life.start();
        let mut tick = kinetio::time::interval(self.every);
        loop {
            if self.life.is_stopped() || ctx.is_cancelled() {
                return Ok(());
            }
            let stop = select(self.life.stopped(), ctx.done());
            match select(stop, tick.tick()).await {
                Either::Left(_) => return Ok(()),
                Either::Right(_) => {
                    if let Err(e) = (self.run)(ctx.clone()).await {
                        self.logger.error("job failed", &[("job", &self.name), ("err", &e)]);
                    }
                }
            }
        }
    }
}

impl Server for Job {
    fn serve(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.serve_loop(ctx))
    }

    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { self.life.stop_and_wait(&ctx).await })
    }

    fn name(&self) -> String {
        format!("job {}", self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::Memory;
    use std::cell::Cell;

    #[test]
    fn runs_on_interval_logs_failures_and_stops() {
        kinetio::block_on(async {
            let n = Rc::new(Cell::new(0));
            let c = n.clone();
            let log = Memory::new();
            let job = Rc::new(
                Job::new("tick", Duration::from_millis(5), async move |_| {
                    c.set(c.get() + 1);
                    if c.get() == 1 {
                        Err(Error::new(Code::UNAVAILABLE, "first fails"))
                    } else {
                        Ok(())
                    }
                })
                .logger(log.logger()),
            );
            let j = job.clone();
            let task = kinetio::spawn(async move { j.serve(Ctx::background()).await });
            kinetio::time::sleep(Duration::from_millis(40)).await;
            job.shutdown(Ctx::background()).await.ok();
            assert!(task.await.is_ok());
            assert!(n.get() >= 2, "ran {} times", n.get());
            assert!(log.lines()[0].contains("job failed"));
            // shutdown twice, and before serve, are both fine
            assert!(job.shutdown(Ctx::background()).await.is_ok());
            let fresh = Job::new("x", Duration::from_secs(1), async |_| Ok(()));
            assert!(fresh.shutdown(Ctx::background()).await.is_ok());
            assert!(fresh.serve(Ctx::background()).await.is_ok());
        });
    }
}
