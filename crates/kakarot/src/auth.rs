//! A typed principal (the authenticated caller) carried in the [`Ctx`].
//! `P` is your own type, so reading it never needs a cast.
//!
//! ```ignore
//! r.layer(auth::bearer(async |ctx, token| verify_jwt(token)));      // transport level
//! let admin = r.group("admin", &[auth::require(|u: &User| ...)]);  // endpoint level
//! let user = auth::from::<User>(&ctx);                              // anywhere below
//! ```

use std::rc::Rc;

use kinetio_http::Request;

use crate::ctx::Ctx;
use crate::endpoint::{Middleware, Next, Op};
use crate::error::{Code, Error, Result};
use crate::httpx::Layer;

struct Principal<P>(P);

/// `ctx` carrying principal `p`.
#[must_use]
pub fn with<P: 'static>(ctx: &Ctx, p: P) -> Ctx {
    ctx.with_value(Principal(p))
}

/// The principal of type `P` carried by `ctx`.
#[must_use]
pub fn from<P: 'static>(ctx: &Ctx) -> Option<&P> {
    ctx.value::<Principal<P>>().map(|p| &p.0)
}

/// An HTTP layer that verifies `Authorization: Bearer <token>` when
/// present and stores the principal in the request's context. Requests
/// without a token pass through; use [`require`] to demand one. A
/// verifier's internal error is reported as unauthorized.
pub fn bearer<P, F>(verify: F) -> Layer
where
    P: 'static,
    F: AsyncFn(&Ctx, &str) -> Result<P> + 'static,
{
    let verify = Rc::new(verify);
    Layer::intercept(async move |ctx: Ctx, req: &Request<'_>| {
        let token = req.header("authorization").and_then(|h| h.strip_prefix("Bearer ")).unwrap_or("");
        if token.is_empty() {
            return Ok(ctx);
        }
        match verify(&ctx, token).await {
            Ok(p) => Ok(with(&ctx, p)),
            Err(e) if e.code == Code::INTERNAL => Err(Error::new(Code::UNAUTHORIZED, "invalid credentials").with_cause(e)),
            Err(e) => Err(e),
        }
    })
}

/// Shared endpoint middleware: the call needs a principal of type `P`,
/// and `check` decides whether it may proceed. It works for every
/// transport that put the principal in the context. A check's internal
/// error is reported as forbidden.
pub fn require<P: 'static>(check: impl Fn(&P) -> Result<()> + 'static) -> Middleware {
    let check = Rc::new(check);
    Middleware::new(async move |ctx: Ctx, _op: Op, next: Next| {
        let Some(p) = from::<P>(&ctx) else {
            return Err(Error::new(Code::UNAUTHORIZED, "authentication required"));
        };
        match check(p) {
            Ok(()) => next.run(ctx).await,
            Err(e) if e.code == Code::INTERNAL => Err(Error::new(Code::FORBIDDEN, "not allowed").with_cause(e)),
            Err(e) => Err(e),
        }
    })
}

/// [`require`] with no check beyond the principal being present.
#[must_use]
pub fn authenticated<P: 'static>() -> Middleware {
    require(|_: &P| Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::{wrap, Endpoint};

    #[derive(Clone, Debug, PartialEq)]
    struct User {
        id: String,
        admin: bool,
    }

    #[test]
    fn require_checks_principal() {
        kinetio::block_on(async {
            let e = Endpoint::new(async |ctx: Ctx, _: ()| Ok(from::<User>(&ctx).unwrap().id.clone()));
            let e = wrap(Op::new("admin", "Do"), e, &[require(|u: &User| if u.admin { Ok(()) } else { Err(Error::internal_msg("no")) })]);
            assert!(e.call(Ctx::background(), ()).await.unwrap_err().is(Code::UNAUTHORIZED));
            let bob = with(&Ctx::background(), User { id: "bob".into(), admin: false });
            assert!(e.call(bob, ()).await.unwrap_err().is(Code::FORBIDDEN));
            let ann = with(&Ctx::background(), User { id: "ann".into(), admin: true });
            assert_eq!(e.call(ann, ()).await.unwrap(), "ann");
        });
    }
}
