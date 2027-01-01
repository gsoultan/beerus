//! Running servers: the [`Server`] trait, [`App`] (many servers on one
//! core, stopped together) and [`serve`] (one `App` per core, stopped on
//! SIGINT or SIGTERM).

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kinetio::sync::{CancellationToken, Notify};

use crate::ctx::Ctx;
use crate::endpoint::BoxFuture;
use crate::error::{Code, Error, Result};
use crate::log::Logger;

/// Anything [`App`] can run: an HTTP server, a gRPC server, a consumer, a
/// job. `serve` runs until the server stops; `shutdown` stops it
/// gracefully. `shutdown` must be safe before `serve` and safe to call
/// twice.
pub trait Server {
    /// Run until stopped. Returning an error stops the whole [`App`].
    fn serve(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>>;
    /// Stop, waiting for work in flight until `ctx` ends.
    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>>;
    /// A name for logs.
    fn name(&self) -> String {
        "server".to_owned()
    }
}

impl<S: Server + ?Sized> Server for Rc<S> {
    fn serve(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        (**self).serve(ctx)
    }
    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        (**self).shutdown(ctx)
    }
    fn name(&self) -> String {
        (**self).name()
    }
}

/// The stop-and-wait state most servers need: `serve` holds a [`Running`]
/// guard and watches [`Lifecycle::stopped`]; `shutdown` calls
/// [`Lifecycle::stop`] and waits. Safe to stop before serving and to stop
/// twice.
#[derive(Default)]
pub struct Lifecycle {
    stop: CancellationToken,
    running: Cell<bool>,
    notify: Notify,
}

impl fmt::Debug for Lifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lifecycle")
            .field("stopped", &self.stop.is_cancelled())
            .field("running", &self.running.get())
            .finish()
    }
}

/// Held by a serving loop; dropping it marks the server finished.
#[derive(Debug)]
pub struct Running<'a>(&'a Lifecycle);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.set(false);
        self.0.notify.notify_waiters();
    }
}

impl Lifecycle {
    /// A new lifecycle, not running and not stopped.
    #[must_use]
    pub fn new() -> Lifecycle {
        Lifecycle::default()
    }

    /// Mark the server as running until the guard drops.
    pub fn start(&self) -> Running<'_> {
        self.running.set(true);
        Running(self)
    }

    /// Whether [`Lifecycle::stop`] was called.
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.stop.is_cancelled()
    }

    /// Wait until [`Lifecycle::stop`] is called.
    pub async fn stopped(&self) {
        self.stop.cancelled().await;
    }

    /// Ask the server to stop.
    pub fn stop(&self) {
        self.stop.cancel();
    }

    /// Ask the server to stop and wait for it, or until `ctx` ends.
    ///
    /// # Errors
    /// The context's error when it ended first.
    pub async fn stop_and_wait(&self, ctx: &Ctx) -> Result<()> {
        self.stop();
        while self.running.get() {
            let notified = self.notify.notified();
            if !self.running.get() {
                break;
            }
            ctx.run(notified).await?;
        }
        Ok(())
    }
}

type StopHook = Rc<dyn Fn(Ctx) -> BoxFuture<'static, Result<()>>>;

/// Runs servers together on one core and shuts them all down when the
/// context ends or the first server fails.
pub struct App {
    /// A name for logs.
    pub name: String,
    /// What to run.
    pub servers: Vec<Rc<dyn Server>>,
    /// Where to log; the default writes to standard error.
    pub logger: Logger,
    /// How long shutdown may take; default 15 s.
    pub shutdown_timeout: Duration,
    /// Called after every server stopped, such as to close a pool.
    pub on_stop: Vec<StopHook>,
}

impl fmt::Debug for App {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("App")
            .field("name", &self.name)
            .field("servers", &self.servers.len())
            .finish_non_exhaustive()
    }
}

impl App {
    /// An app called `name` with no servers yet.
    pub fn new(name: impl Into<String>) -> App {
        App {
            name: name.into(),
            servers: Vec::new(),
            logger: Logger::default(),
            shutdown_timeout: Duration::from_secs(15),
            on_stop: Vec::new(),
        }
    }

    /// Add a server.
    #[must_use]
    pub fn server(mut self, s: impl Server + 'static) -> App {
        self.servers.push(Rc::new(s));
        self
    }

    /// Use `logger`.
    #[must_use]
    pub fn logger(mut self, logger: Logger) -> App {
        self.logger = logger;
        self
    }

    /// Run `f` after every server stopped.
    #[must_use]
    pub fn on_stop<F>(mut self, f: F) -> App
    where
        F: AsyncFn(Ctx) -> Result<()> + 'static,
    {
        let f = Rc::new(f);
        self.on_stop.push(Rc::new(move |ctx| {
            let f = f.clone();
            Box::pin(async move { f(ctx).await })
        }));
        self
    }

    /// Run until `ctx` ends or a server fails, then shut every server down.
    /// Must be called inside a kinetio runtime.
    ///
    /// # Errors
    /// The error of the server that failed first, or of a shutdown. A
    /// cancelled context is a clean stop.
    pub async fn run(&self, ctx: Ctx) -> Result<()> {
        let (ctx, cancel) = ctx.with_cancel();
        let failure: Rc<RefCell<Option<Error>>> = Rc::new(RefCell::new(None));
        let mut tasks = Vec::new();
        for s in &self.servers {
            let (s, ctx, cancel, failure) = (s.clone(), ctx.clone(), cancel.clone(), failure.clone());
            let log = self.logger.clone();
            tasks.push(kinetio::spawn(async move {
                if let Err(e) = s.serve(ctx).await {
                    if e.code != Code::CANCELED {
                        log.error("server failed", &[("server", &s.name()), ("err", &e)]);
                        failure.borrow_mut().get_or_insert(e);
                        cancel.cancel();
                    }
                }
            }));
        }
        self.logger.info("app started", &[("app", &self.name), ("servers", &self.servers.len())]);
        ctx.done().await;
        let cause = failure.borrow().clone();
        let why: &dyn fmt::Display = match &cause {
            Some(e) => e,
            None => &"stopped",
        };
        self.logger.info("app stopping", &[("app", &self.name), ("cause", why)]);

        let sctx = ctx.without_cancel().with_timeout(self.shutdown_timeout);
        let mut errors = Vec::new();
        for s in &self.servers {
            if let Err(e) = s.shutdown(sctx.clone()).await {
                errors.push(e);
            }
        }
        for t in tasks {
            if sctx.run(t).await.is_err() {
                errors.push(Error::new(Code::TIMEOUT, "a server did not stop in time"));
                break;
            }
        }
        for f in &self.on_stop {
            if let Err(e) = f(sctx.clone()).await {
                errors.push(e);
            }
        }
        for e in errors.iter().skip(usize::from(cause.is_none())) {
            self.logger.error("shutdown", &[("err", e)]);
        }
        match cause {
            Some(e) => Err(e),
            None => errors.into_iter().next().map_or(Ok(()), Err),
        }
    }
}

/// Asks every core of [`serve`] to stop. Cloneable and usable from any
/// thread.
#[derive(Clone, Debug, Default)]
pub struct Stop(Arc<AtomicBool>);

impl Stop {
    /// A stop handle that has not fired.
    #[must_use]
    pub fn new() -> Stop {
        Stop::default()
    }

    /// Fire.
    pub fn stop(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Whether it fired.
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// A context that ends when this handle fires; it must be polled on a
    /// kinetio core.
    #[must_use]
    pub fn context(&self) -> Ctx {
        let (ctx, cancel) = Ctx::background().with_cancel();
        let stop = self.clone();
        kinetio::spawn(async move {
            while !stop.is_stopped() && !cancel.is_cancelled() {
                kinetio::time::sleep(Duration::from_millis(50)).await;
            }
            cancel.cancel();
        });
        ctx
    }
}

/// Run one [`App`] per core on `workers` cores until SIGINT or SIGTERM,
/// or until an app on any core fails. `make` is called on each core with
/// its index, so the app it builds need not be `Send`: build listeners,
/// routers and clients inside it. Run singletons such as a scheduled
/// [`Job`](crate::Job) or an outbox relay only where `core == 0`.
///
/// Call it from `main`, before any other thread starts.
///
/// # Errors
/// The first app's error, or a failure to start the runtime.
pub fn serve<F>(workers: usize, make: F) -> Result<()>
where
    F: Fn(usize) -> App + Sync,
{
    serve_until(workers, Stop::new(), true, make)
}

/// As [`serve`], stopping when `stop` fires; signals are handled only when
/// `signals` is true.
///
/// # Errors
/// The first app's error, or a failure to start the runtime.
pub fn serve_until<F>(workers: usize, stop: Stop, signals: bool, make: F) -> Result<()>
where
    F: Fn(usize) -> App + Sync,
{
    #[cfg(unix)]
    if signals {
        use kinetio::signal::{block, Signal};
        block(&[Signal::Interrupt, Signal::Terminate])?;
    }
    let first: Mutex<Option<Error>> = Mutex::new(None);
    let (make, first_ref, stop_ref) = (&make, &first, &stop);
    kinetio::Builder::new().workers(workers.max(1)).run(move |core| async move {
        #[cfg(unix)]
        if signals && core == 0 {
            let stop = stop_ref.clone();
            if let Ok(mut sigs) = kinetio::signal::Signals::new(&[
                kinetio::signal::Signal::Interrupt,
                kinetio::signal::Signal::Terminate,
            ]) {
                kinetio::spawn(async move {
                    let _ = sigs.recv().await;
                    stop.stop();
                });
            }
        }
        let app = make(core);
        let result = app.run(stop_ref.context()).await;
        if let Err(e) = result {
            first_ref
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(e);
            stop_ref.stop();
        }
    })?;
    let e = first.into_inner().unwrap_or_else(PoisonError::into_inner);
    e.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::Memory;

    struct Fake {
        fail: bool,
        life: Lifecycle,
        shut: Cell<u32>,
    }

    impl Server for Fake {
        fn serve(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                let _running = self.life.start();
                if self.fail {
                    return Err(Error::new(Code::UNAVAILABLE, "port in use"));
                }
                let _ = ctx.run(self.life.stopped()).await;
                Ok(())
            })
        }
        fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
            self.shut.set(self.shut.get() + 1);
            Box::pin(async move { self.life.stop_and_wait(&ctx).await })
        }
    }

    fn fake(fail: bool) -> Rc<Fake> {
        Rc::new(Fake { fail, life: Lifecycle::new(), shut: Cell::new(0) })
    }

    #[test]
    fn a_failed_server_stops_the_app_with_its_error() {
        kinetio::block_on(async {
            let (ok, bad) = (fake(false), fake(true));
            let mut app = App::new("t").logger(Memory::new().logger());
            app.servers = vec![ok.clone(), bad.clone()];
            let err = app.run(Ctx::background()).await.err();
            assert_eq!(err.map(|e| e.code), Some(Code::UNAVAILABLE));
            assert_eq!(ok.shut.get(), 1);
            assert_eq!(bad.shut.get(), 1);
        });
    }

    #[test]
    fn a_cancelled_context_is_a_clean_stop() {
        kinetio::block_on(async {
            let s = fake(false);
            let stopped = Rc::new(Cell::new(false));
            let flag = stopped.clone();
            let mut app = App::new("t").logger(Memory::new().logger()).on_stop(async move |_| {
                flag.set(true);
                Ok(())
            });
            app.servers.push(s.clone());
            let ctx = Ctx::background().with_timeout(Duration::from_millis(20));
            assert!(app.run(ctx).await.is_ok());
            assert!(stopped.get());
        });
    }

    #[test]
    fn serve_runs_an_app_per_core_until_stopped() {
        let stop = Stop::new();
        let s2 = stop.clone();
        let started = std::sync::atomic::AtomicUsize::new(0);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            s2.stop();
        });
        let r = serve_until(2, stop, false, |_core| {
            started.fetch_add(1, Ordering::SeqCst);
            App::new("t").logger(Memory::new().logger()).server(Rc::new(Fake {
                fail: false,
                life: Lifecycle::new(),
                shut: Cell::new(0),
            }))
        });
        assert!(r.is_ok());
        assert_eq!(started.load(Ordering::SeqCst), 2);
    }
}
