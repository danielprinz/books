# AGENTS.md

This file provides guidance for AI coding agents working in this repository (compatible with Antigravity, Codex, Claude Code, and similar tools).

## Commands

- **Build:** `mvn clean package` (produces a fat jar at `target/books-<version>-fat.jar` via `maven-shade-plugin`)
- **Run all tests:** `mvn clean test` — always run this after any code change or dependency update
- **Run a single test class:** `mvn test -Dtest=JDBCMainVerticleTest`
- **Run a single test method:** `mvn test -Dtest=JDBCMainVerticleTest#testGetAllBooks`
- **Run the in-memory verticle locally:**
  `mvn exec:java -Dexec.mainClass=com.danielprinz.udemy.books.MainVerticle` (no external deps)
- **Run the JDBC-backed verticle locally:** `MainVerticle.main` is the single entrypoint and switches mode via the
  `JDBC` env var. Set `JDBC=true` to deploy `JDBCMainVerticle` instead (PowerShell: `$env:JDBC="true"; mvn exec:java`,
  bash: `JDBC=true mvn exec:java`). Config is loaded via `ConfigRetriever` from `application.yml` (working directory,
  `src/main/resources/application.yml` fallback) and env vars. Requires a running Postgres on `127.0.0.1:5432` — see
  `postgres.stack.yml` (`docker compose -f postgres.stack.yml up` or `docker stack deploy -c postgres.stack.yml books`).
- **Flyway migrations against local DB:** `mvn flyway:migrate` (url/user/password are configured in `pom.xml` to
  `jdbc:postgresql://127.0.0.1/books`, `postgres`, `secret`)
- **Docker image via Jib:** `mvn compile jib:build` (pushes to `localhost:5000/...`; local registry setup documented in
  `README.md`)

Java release target is **25** (see `maven-compiler-plugin` config). Tests use JUnit 6 via `org.junit:junit-bom` and
`vertx-junit5` + `@ExtendWith(VertxExtension.class)`.

## Architecture

There are **two parallel HTTP verticles** that expose the same `/books` REST API on port `8888`, backed by different
stores. `MainVerticle.main` is the **single entrypoint** and picks which one to deploy based on the `JDBC` env var.

1. `com.danielprinz.udemy.books.MainVerticle` — in-memory store via `InMemoryBookStore`. No external dependencies.
   This is the default (`JDBC` unset/false) and what the shaded fat jar's manifest points to (`main.class` property in
   `pom.xml`).
2. `com.danielprinz.udemy.books.jdbc.JDBCMainVerticle` — Postgres-backed store via `JDBCBookRepository` (uses
   `vertx-jdbc-client` → `JDBCPool`). Deployed by `MainVerticle.main` when `JDBC=true`; has no `main` of its own.
   `MainVerticle.main` loads config through `ConfigRetriever` from `application.yml` and env vars, then deploys
   `JDBCMainVerticle`, which programmatically runs Flyway on startup.

**Flyway layout is split intentionally:**

- `src/main/resources/db/migration/` — schema migrations.
- `src/main/resources/db/test_data/` — seed data migrations. Currently `JDBCMainVerticle` always passes both
  `db/migration` and `db/test_data` to Flyway on startup (the earlier `dev_mode` flag was simplified/removed; making
  seed data configurable is a tracked improvement item).

**Tests use Testcontainers** (`postgres:17.9-alpine`) and run Flyway against the container before deploying the verticle
with a config pointing at the container's JDBC URL. There is no external DB requirement for `mvn test`, only Docker.

**Static frontend** is served from `src/main/resources/webroot/index.html` (Vue.js 3) via `StaticHandler` on the same
router as the REST API.

All five `/books` endpoints (`getAll`, `getBookByISBN`, `createBook`, `updateBook`, `deleteBook`) on `JDBCMainVerticle`
are wired to `JDBCBookRepository`. The `MainVerticle` variant remains the in-memory entrypoint via `InMemoryBookStore`.

## Vert.x 5 Conventions

The project runs on **Vert.x 5.2.5** (`vertx.version` in `pom.xml`). Keep new code on the 5.x idioms — do not
reintroduce 4.x patterns:

- **Verticles extend `io.vertx.core.VerticleBase`**, not `AbstractVerticle`. Override
  `public Future<?> start() throws Exception` and *return* the terminal Future (typically
  `vertx.createHttpServer()...listen(port)`); chain side effects with `.onSuccess(...)` rather than branching on
  `.onComplete(...)`. Do not accept a `Promise<Void>` parameter — that was the 4.x signature.
- **No `io.vertx.core.Launcher`.** `MainVerticle.main` is the only `main` — it calls `Vertx.vertx()` and
  `vertx.deployVerticle(...)` directly, branching on the `JDBC` env var to deploy either `MainVerticle` or
  `JDBCMainVerticle`; the fat-jar manifest points at `MainVerticle`. If a CLI launcher is ever needed, add
  `vertx-launcher-application` — do not resurrect `Launcher`.
- **Declare `jackson-databind` explicitly.** `vertx-core` marks `com.fasterxml.jackson.core:jackson-databind` as
  optional; keep it declared (version managed by `vertx-stack-depchain`) so `JsonObject.mapTo` / `mapFrom` work.
- **Keep `org.junit:junit-bom` before `vertx-stack-depchain`** in `<dependencyManagement>` so `junit-jupiter-params`
  (transitively pulled by `vertx-junit5`) stays aligned with the JUnit 6 version.
- **Exclude unused JDBC drivers.** `vertx-jdbc-client` transitively pulls `ojdbc11`; keep it excluded while using
  PostgreSQL.
- **Repositories chain `.map` / `.compose` on the Future returned by `Pool.query(...).execute(...)`** instead of
  wrapping calls in `Promise.promise()` + `onComplete` forwarding. For row-count validation, prefer
  `.compose(rs -> rs.rowCount() == 1 ? Future.succeededFuture() : Future.failedFuture(...))`. `JDBCBookRepository` is
  the reference example.
- Tests use `VertxExtension` / `VertxTestContext` / `WebClient`.
