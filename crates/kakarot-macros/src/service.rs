use std::fmt::Write;

use proc_macro::{Delimiter, Group, TokenStream, TokenTree};

use crate::parse::{self, generic_of, is_ident, is_punct, kv, pascal, shouty, split_commas, text, Res};

#[derive(PartialEq, Eq)]
enum Kind {
    Unary,
    ServerStream,
    ClientStream,
    Bidi,
}

struct Method {
    name: String,
    op: String,
    kind: Kind,
    input: String,
    output: String,
    http: Option<String>,
    grpc: bool,
    queue: Option<String>,
}

const OURS: [&str; 3] = ["http", "grpc", "queue"];

fn is_ours(toks: &[TokenTree], i: usize) -> bool {
    is_punct(&toks[i], '#')
        && matches!(toks.get(i + 1), Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Bracket
            && g.stream().into_iter().next().is_some_and(|t| OURS.contains(&t.to_string().as_str())))
}

/// The trait's body without our attributes.
fn clean(body: &[TokenTree]) -> TokenStream {
    let mut out = Vec::new();
    let mut i = 0;
    while i < body.len() {
        if is_ours(body, i) {
            i += 2;
            continue;
        }
        out.push(body[i].clone());
        i += 1;
    }
    out.into_iter().collect()
}

fn method(attrs: &[parse::Attr], toks: &[TokenTree]) -> Res<Option<Method>> {
    let is_async = toks.iter().take_while(|t| !is_ident(t, "fn")).any(|t| is_ident(t, "async"));
    let Some(fn_at) = toks.iter().position(|t| is_ident(t, "fn")) else { return Ok(None) };
    let name = toks.get(fn_at + 1).map(ToString::to_string).ok_or("expected a method name")?;
    let Some(TokenTree::Group(args)) = toks.get(fn_at + 2) else {
        return Err(format!("{name}: expected (&self, ctx: Ctx, input: In)"));
    };
    let args: Vec<TokenTree> = args.stream().into_iter().collect();
    let args = split_commas(&args);
    let arg_ty = |a: &Vec<TokenTree>| -> Res<String> {
        let colon = a.iter().position(|t| is_punct(t, ':')).ok_or_else(|| format!("{name}: expected `name: Type`"))?;
        Ok(text(&a[colon + 1..]))
    };
    let arrow = toks.windows(2).position(|w| is_punct(&w[0], '-') && is_punct(&w[1], '>'));
    let ret = match arrow {
        Some(a) => {
            let end = toks[a + 2..].iter().position(|t| is_punct(t, ';') || matches!(t, TokenTree::Group(g) if g.delimiter() == Delimiter::Brace)).map_or(toks.len(), |e| a + 2 + e);
            text(&toks[a + 2..end])
        }
        None => String::new(),
    };
    let shape = format!("{name}: expected `async fn {name}(&self, ctx: Ctx, input: In) -> Result<Out>`, `fn {name}(&self, ctx: Ctx, input: In) -> Messages<Out>`, `async fn {name}(&self, ctx: Ctx, input: Messages<In>) -> Result<Out>` or `async fn {name}(&self, ctx: Ctx, input: Messages<In>, out: Sink<Out>) -> Result<()>`");
    let (kind, input, output) = match (is_async, args.len()) {
        (true, 3) => {
            let input = arg_ty(&args[2])?;
            let out = generic_of(&ret, "Result").ok_or_else(|| shape.clone())?;
            match generic_of(&input, "Messages") {
                Some(i) => (Kind::ClientStream, i, out),
                None => (Kind::Unary, input, out),
            }
        }
        (true, 4) => {
            let i = generic_of(&arg_ty(&args[2])?, "Messages").ok_or_else(|| shape.clone())?;
            let o = generic_of(&arg_ty(&args[3])?, "Sink").ok_or_else(|| shape.clone())?;
            (Kind::Bidi, i, o)
        }
        (false, 3) => {
            let out = generic_of(&ret, "Messages").ok_or_else(|| shape.clone())?;
            (Kind::ServerStream, arg_ty(&args[2])?, out)
        }
        _ => return Err(shape),
    };
    let mut m = Method { op: pascal(&name), name, kind, input, output, http: None, grpc: false, queue: None };
    for a in attrs {
        match a.name.as_str() {
            "http" => {
                let args = a.args.as_ref().ok_or("expected #[http(\"METHOD /path\")]")?;
                m.http = kv(args)?.into_iter().find_map(|(k, v)| v.filter(|_| k.is_empty()));
                if m.http.is_none() {
                    return Err("expected #[http(\"METHOD /path\")]".into());
                }
            }
            "grpc" => m.grpc = true,
            "queue" => {
                let args = a.args.as_ref().ok_or("expected #[queue(\"topic\")]")?;
                m.queue = kv(args)?.into_iter().find_map(|(k, v)| v.filter(|_| k.is_empty()));
                if m.queue.is_none() {
                    return Err("expected #[queue(\"topic\")]".into());
                }
                if m.kind != Kind::Unary {
                    return Err(format!("{}: only request-response methods can consume a queue", m.name));
                }
            }
            _ => {}
        }
    }
    Ok(Some(m))
}

pub fn expand(attr: TokenStream, item: TokenStream) -> Res<String> {
    let group = kv(&attr)?.into_iter().find_map(|(k, v)| v.filter(|_| k.is_empty())).ok_or("expected #[kakarot::service(\"name\")]")?;
    let toks: Vec<TokenTree> = item.into_iter().collect();
    let mut i = 0;
    parse::attrs(&toks, &mut i);
    let vis = parse::skip_vis(&toks, &mut i);
    if !toks.get(i).is_some_and(|t| is_ident(t, "trait")) {
        return Err("#[kakarot::service] goes on a trait".into());
    }
    let trait_name = toks.get(i + 1).map(ToString::to_string).ok_or("expected a trait name")?;
    let body_at = toks.iter().rposition(|t| matches!(t, TokenTree::Group(g) if g.delimiter() == Delimiter::Brace)).ok_or("expected a trait body")?;
    let TokenTree::Group(body) = &toks[body_at] else { unreachable!() };
    let body: Vec<TokenTree> = body.stream().into_iter().collect();

    // Split the body into items.
    let mut methods = Vec::new();
    let mut j = 0;
    while j < body.len() {
        let attrs = parse::attrs(&body, &mut j);
        let start = j;
        while j < body.len() && !is_punct(&body[j], ';') && !matches!(&body[j], TokenTree::Group(g) if g.delimiter() == Delimiter::Brace) {
            j += 1;
        }
        j += 1;
        if let Some(m) = method(&attrs, &body[start..j.min(body.len())])? {
            methods.push(m);
        }
    }

    let short = trait_name.strip_suffix("Service").filter(|s| !s.is_empty()).unwrap_or(&trait_name).to_owned();
    let eps = format!("{short}Endpoints");
    let grpc_ty = format!("{short}Grpc");
    let any_grpc = methods.iter().any(|m| m.grpc);
    let pv = if vis.is_empty() { String::new() } else { format!("{vis} ") };
    const K: &str = "::kakarot";

    let mut out = String::new();
    // The trait, without our attributes.
    let mut cleaned: Vec<TokenTree> = toks[..body_at].to_vec();
    let mut g = Group::new(Delimiter::Brace, clean(&body));
    g.set_span(toks[body_at].span());
    cleaned.push(TokenTree::Group(g));
    let cleaned: TokenStream = cleaned.into_iter().collect();
    let _ = write!(out, "{cleaned}");

    let (mut fields, mut make, mut http, mut queue, mut consts, mut grpc, mut client) =
        (String::new(), String::new(), String::new(), String::new(), String::new(), String::new(), String::new());
    for m in &methods {
        let (n, op, i, o) = (&m.name, &m.op, &m.input, &m.output);
        let (field_ty, ctor, remote) = match m.kind {
            Kind::Unary => (
                format!("{K}::Endpoint<{i}, {o}>"),
                format!("(&{K}::middleware::probe::Probe::<{i}, {o}>::new()).wrap({K}::Endpoint::new(async move |ctx: {K}::Ctx, input: {i}| svc.{n}(ctx, input).await))"),
                format!("{K}::Endpoint::new(async move |ctx: {K}::Ctx, input: {i}| c.invoke::<{i}, {o}>(&ctx, {op:?}, &input).await)"),
            ),
            Kind::ServerStream => (
                format!("{K}::ServerStream<{i}, {o}>"),
                format!("{K}::ServerStream::new(move |ctx: {K}::Ctx, input: {i}| svc.{n}(ctx, input))"),
                format!(
                    "{K}::ServerStream::new(move |ctx: {K}::Ctx, input: {i}| {{ let c = c.clone(); {K}::Messages::generate(async move |y: {K}::Yielder<{o}>| {{ \
                     let mut m = c.receive::<{i}, {o}>(&ctx, {op:?}, &input).await?; while let Some(x) = m.next().await {{ y.send(x?).await; }} Ok(()) }}) }})"
                ),
            ),
            Kind::ClientStream => (
                format!("{K}::ClientStream<{i}, {o}>"),
                format!("{K}::ClientStream::new(async move |ctx: {K}::Ctx, input: {K}::Messages<{i}>| svc.{n}(ctx, input).await)"),
                format!("{K}::ClientStream::new(async move |ctx: {K}::Ctx, input: {K}::Messages<{i}>| c.send::<{i}, {o}>(&ctx, {op:?}, input).await)"),
            ),
            Kind::Bidi => (
                format!("{K}::BidiStream<{i}, {o}>"),
                format!("{K}::BidiStream::new(async move |ctx: {K}::Ctx, input: {K}::Messages<{i}>, out: {K}::Sink<{o}>| svc.{n}(ctx, input, out).await)"),
                format!(
                    "{K}::BidiStream::new(async move |ctx: {K}::Ctx, input: {K}::Messages<{i}>, out: {K}::Sink<{o}>| {{ \
                     let mut m = c.duplex::<{i}, {o}>(&ctx, {op:?}, input).await?; while let Some(x) = m.next().await {{ out.send(x?).await?; }} Ok(()) }})"
                ),
            ),
        };
        let _ = write!(fields, "/// `{trait_name}::{n}`.\n{pv}{n}: {field_ty},");
        let _ = write!(make, "{n}: {{ let svc = svc.clone(); {ctor} }},");
        if let Some(pattern) = &m.http {
            let opts = format!("{K}::httpx::Opts::new().name({op:?})");
            let _ = match m.kind {
                Kind::Unary => write!(http, "g.handle_with({pattern:?}, self.{n}.clone(), {opts});"),
                Kind::ServerStream => write!(http, "g.stream_with({pattern:?}, self.{n}.clone(), {opts});"),
                Kind::ClientStream => write!(http, "g.upload_with({pattern:?}, self.{n}.clone(), {opts});"),
                Kind::Bidi => write!(
                    http,
                    "{K}::wsx::handle(&g, {pattern:?}, self.{n}.clone(), {K}::wsx::Options {{ name: Some({op:?}.to_owned()), ..::core::default::Default::default() }});"
                ),
            };
        }
        if let Some(topic) = &m.queue {
            let c = format!("{}_TOPIC", shouty(n));
            let _ = write!(consts, "/// The topic `{trait_name}::{n}` consumes.\npub const {c}: {K}::queue::Topic<{i}> = {K}::queue::Topic::new({topic:?});");
            let _ = write!(queue, "c.handle_with(Self::{c}, {op:?}, self.{n}.clone(), mws);");
        }
        if m.grpc {
            let _ = match m.kind {
                Kind::Unary => write!(grpc, "svc.unary({op:?}, self.{n}.clone());"),
                Kind::ServerStream => write!(grpc, "svc.server_stream({op:?}, self.{n}.clone());"),
                Kind::ClientStream => write!(grpc, "svc.client_stream({op:?}, self.{n}.clone());"),
                Kind::Bidi => write!(grpc, "svc.bidi({op:?}, self.{n}.clone());"),
            };
            let _ = write!(client, "{n}: {{ let c = c.clone(); {remote} }},");
        } else {
            let unexposed = format!("{K}::Error::new({K}::Code::UNAVAILABLE, \"{op} is not exposed over gRPC\")");
            let stub = match m.kind {
                Kind::Unary => format!("{K}::Endpoint::new(async |_ctx: {K}::Ctx, _input: {i}| Err({unexposed}))"),
                Kind::ServerStream => format!("{K}::ServerStream::new(|_ctx: {K}::Ctx, _input: {i}| {K}::Messages::error({unexposed}))"),
                Kind::ClientStream => format!("{K}::ClientStream::new(async |_ctx: {K}::Ctx, _input: {K}::Messages<{i}>| Err({unexposed}))"),
                Kind::Bidi => format!("{K}::BidiStream::new(async |_ctx: {K}::Ctx, _input: {K}::Messages<{i}>, _out: {K}::Sink<{o}>| Err({unexposed}))"),
            };
            let _ = write!(client, "{n}: {stub},");
        }
    }

    let _ = write!(
        out,
        "/// One typed endpoint or stream per method of [`{trait_name}`].
        #[derive(Clone)]
        {pv}struct {eps} {{ {fields} }}

        impl ::core::fmt::Debug for {eps} {{
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {{ f.write_str({eps:?}) }}
        }}

        impl {eps} {{
            {consts}

            /// The endpoints of `svc`. Requests that implement `Validate` are validated first.
            #[allow(unused_variables)]
            {pv}fn new<S: {trait_name} + 'static>(svc: ::std::rc::Rc<S>) -> {eps} {{
                #[allow(unused_imports)]
                use {K}::middleware::probe::{{PassThrough as _, Validating as _}};
                {eps} {{ {make} }}
            }}

            /// Mount every `#[http]` method on `r`, in a group named `{group}` with `mws`.
            #[allow(unused_variables)]
            {pv}fn register_http(&self, r: &{K}::httpx::Router, mws: &[{K}::Middleware]) {{
                let g = r.group({group:?}, mws);
                {http}
            }}

            /// Bind every `#[queue]` method to its topic on `c`, with `mws`.
            #[allow(unused_variables)]
            {pv}fn register_queue(&self, c: &{K}::queue::Consumer, mws: &[{K}::Middleware]) {{
                {queue}
            }}
        }}"
    );
    if any_grpc {
        let _ = write!(
            out,
            "{K}::grpc_service!({vis} {grpc_ty} = \"{group}.{trait_name}\");

            impl {eps} {{
                /// The gRPC service of every `#[grpc]` method, with `mws` shared by all of them.
                {pv}fn grpc(&self, mws: &[{K}::Middleware]) -> {K}::grpcx::Service<{grpc_ty}> {{
                    let svc = {K}::grpcx::Service::<{grpc_ty}>::new(mws);
                    {grpc}
                    svc
                }}

                /// The same endpoints, each calling the remote service through `client`
                /// (made for `\"{group}.{trait_name}\"`). Methods without `#[grpc]` fail
                /// as unavailable.
                {pv}fn grpc_client(client: {K}::grpcx::Client) -> {eps} {{
                    let c = ::std::rc::Rc::new(client);
                    let _ = &c;
                    {eps} {{ {client} }}
                }}
            }}"
        );
    }
    Ok(out)
}
