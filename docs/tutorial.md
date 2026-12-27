# Tutorial: a service from nothing

You need Rust 1.85 or newer on Linux (kinetio runs on io_uring). A database is only needed to run the server, not to develop or test.

## 1. Scaffold

```console
$ cargo install --path crates/kakarot-cli     # the `kakarot` command
$ kakarot new notes-api
$ cd notes-api
$ cargo test
$ kakarot check
```

`kakarot new <name> [dir] [--path <beerus checkout>]` writes a crate with one module per layer. `--path` points the dependencies at a local checkout instead of crates.io.

| Module | Layer | What it holds |
|---|---|---|
| `domain` | DTOs and validation | the types every layer passes, with `Validate` |
| `usecase` | business rules and the ports (traits) they need | one type per operation |
| `service` | the API: a `#[kakarot::service]` trait | routes, gRPC and topics as attributes |
| `data` | PostgreSQL repositories that implement the ports | SQL with bound parameters |
| `app` | the wiring, by hand | endpoints, routers, servers, one `App` per core |

`kakarot check` enforces the direction: `domain` uses nothing of the others, `usecase` only `domain`, and so on, and no layer but `data` and `app` touches a database or broker crate.

## 2. Add an operation, test first

Say notes can be archived. Start with the domain type and its validation:

```rust
// src/domain.rs
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct ArchiveNote {
    #[proto(1)]
    #[http(path = "id")]
    pub id: String,
}

impl Validate for ArchiveNote {
    fn validate(&self) -> Result<()> {
        if self.id.is_empty() {
            return Err(Error::invalid("invalid request", [("id", "required")]));
        }
        Ok(())
    }
}
```

Write the usecase test before the usecase. The repository is a trait the usecase declares, so the test uses a small in-memory one and no database:

```rust
// tests/archive.rs
#[test]
fn archive_unknown_note() {
    kinetio::block_on(async {
        let uc = usecase::ArchiveNote { notes: Rc::new(MemNotes::default()) };
        let r = uc.execute(Ctx::background(), domain::ArchiveNote { id: "missing".into() }).await;
        kakarot::testkit::want_code(&r, Code::NOT_FOUND);
    });
}
```

Then the usecase, with the port method it needs added to `NoteRepository`:

```rust
// src/usecase.rs
pub struct ArchiveNote<R> {
    pub notes: Rc<R>,
}

impl<R: NoteRepository> Usecase<domain::ArchiveNote, Note> for ArchiveNote<R> {
    async fn execute(&self, ctx: Ctx, input: domain::ArchiveNote) -> Result<Note> {
        self.notes.archive(&ctx, &input.id).await
    }
}
```

## 3. Expose it

Add one method to the service trait, with its route as an attribute, and implement it by calling the usecase:

```rust
// src/service.rs
#[http("POST /notes/{id}/archive")]
#[grpc]
async fn archive_note(&self, ctx: Ctx, input: ArchiveNote) -> Result<Note>;
```

The macro adds the endpoint to `NoteEndpoints`, the route to `register_http` and the method to the gRPC service. There is nothing to generate. A malformed attribute is a compile error at that line.

## 4. Test the API

`testkit::TestServer` serves the real router on a local port: decoding, validation, the usecase and the error mapping.

```rust
let srv = TestServer::start(app::router(&eps, &Logger::discard())).await;
let res = srv.send::<Note>("POST", "/notes/n1/archive", Body::None, &[]).await;
assert_eq!(res.status, 201); // POST answers 201 unless the route says otherwise
assert_eq!(srv.send::<Ignore>("POST", "/notes/nope/archive", Body::None, &[]).await.status, 404);
srv.stop().await;
```

## 5. Store it

Implement `archive` in `src/data.rs` with `kakarot-postgres`. Rows stay inside `data`; the repository returns domain types. Repository tests are the only ones that need a database, and they skip themselves unless `DATABASE_URL` is set.

## 6. Check and run

```console
$ cargo test
$ kakarot proto        # api/note.proto, for gRPC clients in other languages
$ kakarot check
$ DATABASE_URL=postgres://localhost/notes AUTO_MIGRATE=1 cargo run
$ curl -XPOST localhost:8080/notes -d '{"title":"hi"}'
```

`kakarot check` fails when a layer uses something it must not (a usecase using `kakarot::httpx`, for example), when a route is malformed or bound twice, when a topic is handled twice, or when `api/*.proto` is out of date. Run it in CI.

## Where to go next

- More transports for the same method: add `#[grpc]` or `#[queue("topic")]`.
- [Events](events.md) for work that happens after the response.
- `examples/checkout` for a full flow with payment, shipping, compensation and expiry.
