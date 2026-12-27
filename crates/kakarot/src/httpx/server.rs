use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::rc::Rc;

use kinetio::net::TcpListener;
use kinetio_http::stream::{BodyReader, ResponseWriter};
use kinetio_http::{Config, Method, Request, Response, RouteError, Shutdown};

use super::layer::{self, options_target, RouteInfo};
use super::{method_router, Router, Target};
use crate::app::Lifecycle;
use crate::ctx::Ctx;
use crate::endpoint::BoxFuture;
use crate::error::{Code, Error, Result};

/// The methods a pattern without one answers.
const ANY: [Method; 5] = [Method::Get, Method::Post, Method::Put, Method::Delete, Method::Patch];

/// A built [`Router`], served by kinetio-http.
pub struct Service {
    inner: kinetio_http::Router,
}

impl fmt::Debug for Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Service").field("error", &self.inner.error()).finish()
    }
}

impl Service {
    pub(crate) fn new(router: &Router) -> Service {
        let shared = router.shared().clone();
        let mut paths: BTreeMap<String, Vec<(Method, Rc<RouteInfo>, Target)>> = BTreeMap::new();
        for e in shared.entries.borrow().iter() {
            let routes = paths.entry(e.path.clone()).or_default();
            match e.method {
                Some(m) => routes.push((m, e.info.clone(), e.target.clone())),
                None => routes.extend(ANY.iter().map(|m| (*m, e.info.clone(), e.target.clone()))),
            }
        }
        let mut inner = kinetio_http::Router::new();
        for (path, mut routes) in paths {
            let options = match routes.iter().position(|(m, ..)| *m == Method::Options) {
                Some(i) => {
                    let (_, info, target) = routes.remove(i);
                    (info, target)
                }
                None => {
                    let mut allow: Vec<&str> = routes.iter().map(|(m, ..)| m.as_str()).collect();
                    if routes.iter().any(|(m, ..)| *m == Method::Get) && !routes.iter().any(|(m, ..)| *m == Method::Head) {
                        allow.push("HEAD");
                    }
                    allow.push("OPTIONS");
                    allow.dedup();
                    let info = Rc::new(RouteInfo {
                        method: Some(Method::Options),
                        pattern: format!("OPTIONS {path}"),
                        service: "".into(),
                        name: format!("OPTIONS {path}"),
                    });
                    (info, options_target(allow.join(", ")))
                }
            };
            inner = inner.route(&path, method_router(routes, options, &shared));
        }
        let fallback_shared = shared.clone();
        let not_found = Rc::new(RouteInfo { method: None, pattern: String::new(), service: "".into(), name: "not found".into() });
        let target = super::plain(|ctx, req: &Request<'_>| {
            let path = req.path().to_owned();
            Box::pin(async move { super::write_error(&ctx, &Error::new(Code::NOT_FOUND, format!("no route for {path}"))) })
        });
        let Target::Plain(f) = target else { unreachable!() };
        inner = inner.fallback(async move |req: Request<'_>| layer::run_plain(&fallback_shared, &not_found, &f, &req).await);
        Service { inner }
    }

    /// The first invalid or conflicting route, if any; while there is
    /// one, every request is answered `500`.
    #[must_use]
    pub fn error(&self) -> Option<&RouteError> {
        self.inner.error()
    }
}

impl kinetio_http::Service for Service {
    fn call(&self, req: Request<'_>) -> impl std::future::Future<Output = Response> {
        self.inner.call(req)
    }

    fn is_stream(&self, req: &Request<'_>) -> bool {
        self.inner.is_stream(req)
    }

    fn call_stream(&self, req: Request<'_>, body: BodyReader, response: ResponseWriter) -> impl std::future::Future<Output = ()> {
        self.inner.call_stream(req, body, response)
    }
}

/// Serves a [`Router`] on this core as a [`kakarot::Server`](crate::Server).
/// Under [`serve`](crate::serve) every core binds the same address with
/// `SO_REUSEPORT` and the kernel spreads connections.
pub struct Server {
    router: Router,
    listener: RefCell<Option<TcpListener>>,
    addr: SocketAddr,
    config: Config,
    shutdown: Shutdown,
    life: Lifecycle,
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server").field("addr", &self.addr).finish_non_exhaustive()
    }
}

impl Server {
    /// Bind `addr` (with `SO_REUSEPORT`) for `router`.
    ///
    /// # Errors
    /// The bind failure.
    pub fn bind(addr: impl ToSocketAddrs, router: Router) -> io::Result<Server> {
        Ok(Server::on(TcpListener::bind_reuseport(addr)?, router))
    }

    /// Serve `router` on a listener of your own.
    #[must_use]
    pub fn on(listener: TcpListener, router: Router) -> Server {
        let addr = listener.local_addr().unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
        Server {
            router,
            listener: RefCell::new(Some(listener)),
            addr,
            config: Config::default(),
            shutdown: Shutdown::new(),
            life: Lifecycle::new(),
        }
    }

    /// Replace the kinetio-http configuration (timeouts, body size).
    #[must_use]
    pub fn config(mut self, config: Config) -> Server {
        self.config = config;
        self
    }

    /// The bound address.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl crate::app::Server for Server {
    fn serve(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let Some(listener) = self.listener.borrow_mut().take() else {
                return Err(Error::internal_msg("httpx: server already served"));
            };
            if self.life.is_stopped() {
                return Ok(());
            }
            let _running = self.life.start();
            self.router.set_base(ctx.without_cancel());
            let service = self.router.build();
            if let Some(e) = service.error() {
                return Err(Error::internal_msg(format!("httpx: invalid route: {e:?}")));
            }
            kinetio_http::serve_on(listener, service, self.config, Some(self.shutdown.clone()))
                .await
                .map_err(Error::from)
        })
    }

    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.shutdown.shutdown();
            self.life.stop_and_wait(&ctx).await
        })
    }

    fn name(&self) -> String {
        format!("http {}", self.addr)
    }
}

