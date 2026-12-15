# pg_otel_exporter

A PostgreSQL extension (built with [pgrx]) that emits OpenTelemetry **logs, traces and
metrics**, configurable directly in `postgresql.conf`.

- **Traces** — every executed statement becomes a span (executor hooks +
  `ProcessUtility` hook), nested under the wrapping `transaction` span of an
  explicit transaction block (`BEGIN` … `COMMIT`). Statements run from inside
  other statements (functions, SPI, CTEs with subqueries) become child spans
  of the outer statement.
- **Trace-context propagation** — apps can attach a query to a distributed
  trace by passing a W3C `traceparent` through either of two sources:
  a sqlcommenter-style SQL comment, or a `traceparent` procedure call inside
  the request's transaction (see
  [Trace-context propagation](#trace-context-propagation)).
- **Metrics** — a background worker samples `pg_stat_*` views on an interval
  and exports the metric set of otelcol-contrib's Postgres receiver
  (`postgresql.commits`, `postgresql.connections`, `postgresql.database_size`,
  bgwriter/checkpointer counters, replication lag, ...).
- **Logs** — `emit_log_hook` exports server log messages as OTel log records,
  correlated (trace id / span id) with the query that caused them.

[pgrx]: https://github.com/pgcentralfoundation/pgrx

## Requirements

- PostgreSQL 13–19
- `shared_preload_libraries = 'pg_otel_exporter'` — required for the metrics
  background worker; also enables log capture in auxiliary processes
- An OTLP/HTTP endpoint (e.g. an OpenTelemetry Collector on
  `http://localhost:4318`)

## Installation

### Pre-built

Each [release] ships a tarball per Postgres major version (14–19), OS
(Linux/MacOS) and architecture (amd64/arm64), containing the shared library
plus the `.control` and SQL files.
This installation requires `pg_config` binary for the target Postgres on your `PATH`

**Linux (amd64/arm64)**

```sh
curl -LO https://github.com/its-the-shrimp/pg_otel_exporter/releases/latest/download/pg_otel_exporter-<version>-pg<NN>-linux-<arch>.tar.gz
tar -xzf pg_otel_exporter-<version>-pg<NN>-linux-<arch>.tar.gz
sudo cp pg_otel_exporter.so "$(pg_config --pkglibdir)/"
sudo cp pg_otel_exporter.control pg_otel_exporter--<version>.sql "$(pg_config --sharedir)/extension/"
```

**macOS (arm64)**
```sh
curl -LO https://github.com/its-the-shrimp/pg_otel_exporter/releases/latest/download/pg_otel_exporter-<version>-pg<NN>-macos-arm64.tar.gz
tar -xzf pg_otel_exporter-<version>-pg<NN>-macos-arm64.tar.gz
cp pg_otel_exporter.dylib "$(pg_config --pkglibdir)/"
cp pg_otel_exporter.control pg_otel_exporter--<version>.sql "$(pg_config --sharedir)/extension/"
```

[release]: https://github.com/its-the-shrimp/pg_otel_exporter/releases

### From source

Build with [pgrx] and install into a pgrx-managed Postgres. The crate has no
default Postgres version: pick one explicitly (`pg14`–`pg19`); a build without
a version feature fails at compile time.

```sh
cargo pgrx init            # once, per Postgres version
cargo pgrx install --release --no-default-features -F pg17
```

## Setup

In `postgresql.conf`:

```ini
shared_preload_libraries = 'pg_otel_exporter'
pg_otel_exporter.endpoint = 'http://localhost:4318'   # OTLP/HTTP base URL
```

Then in each database: `CREATE EXTENSION pg_otel_exporter;`

## Configuration

All configuration lives in `postgresql.conf` (GUCs are `USERSET`, so they can
also be changed per-database, per-role or per-session and be reloaded with
`pg_reload_conf()`).

### Standard OpenTelemetry values

These are equivalent to the standard OpenTelemetry environment variables, minus the
`OTEL_` / `OTEL_EXPORTER_OTLP_` prefixes.

| GUC | Default | Meaning |
| --- | --- | --- |
| `pg_otel_exporter.sdk_disabled` | `false` | When true, no signals are exported. |
| `pg_otel_exporter.endpoint` | `http://127.0.0.1:4318` | OTLP/HTTP base URL; signals are POSTed to `{endpoint}/v1/traces\|metrics\|logs`. |
| `pg_otel_exporter.service_name` | `postgresql` | `service.name` resource attribute. |
| `pg_otel_exporter.traces_sampler_arg` | `1.0` | Sampling probability for root spans (queries without a propagated traceparent). |
| `pg_otel_exporter.bsp_schedule_delay` | `1000` | How often buffered telemetry is POSTed. |
| `pg_otel_exporter.bsp_max_export_batch_size` | `512` | Max events per export request. |
| `pg_otel_exporter.log_level` | `warning` | Minimum level to export; accepts Postgres levels: `debug5`…`debug1`, `info`, `notice`, `warning`, `error`, `log`, `fatal`, `panic`. |
| `pg_otel_exporter.metric_export_interval` | `60000` | How often the metrics background worker samples `pg_stat_*` views (1000–3600000). |

### pg_otel_exporter-specific values

| GUC | Default | Meaning |
| --- | --- | --- |
| `pg_otel_exporter.traces` | `on` | Report each executed statement as a span, wrapped in a `transaction` span per explicit transaction block. |
| `pg_otel_exporter.transaction_spans` | `on` | Wrap each explicit transaction block's statements in a `transaction` span. When off, no such span is created: each query span nests directly under the caller's span instead, and carries the ID the transaction span would have had as a `db.transaction_id` attribute. |
| `pg_otel_exporter.metrics` | `on` | Enable the metrics background worker. |
| `pg_otel_exporter.logs` | `on` | Export server log messages. |

## Exported signals

### Traces

| Attribute | Value |
| --- | --- |
| span name & `db.operation.name` | the command tag: `SELECT`, `INSERT`, `ALTER TABLE`, ... (`transaction` spans keep the name `transaction` and no operation) |
| `db.system.name` | `postgresql` |
| `db.namespace` | database executing the statement |
| `server.address` / `server.port` | host name and port of this PostgreSQL instance |
| `db.query.text` | full statement text (`transaction` spans omit it) |
| `db.rows_affected` | rows processed |
| `db.transaction_id` | ID the transaction span would have carried; on query spans of explicit transaction blocks when `transaction_spans` is off |

Statement spans are `CLIENT` spans and follow the stable OpenTelemetry DB
semantic conventions, so backends such as OpenObserve recognize them as
database activity.

Explicit transaction blocks get a `transaction` span wrapping their
statements: it starts when the block's first captured statement runs (its
start time is backdated to the `BEGIN`), ends at pre-commit (or `PREPARE
TRANSACTION`), and is marked as errored when the transaction aborts. Every
statement of the block, and every log record the transaction raises, nests
under it.

With `pg_otel_exporter.transaction_spans` off, no `transaction` span is
created. Each statement of the block then resolves its own propagated context
and nests directly under the caller's span instead; every query span of the
block carries a `db.transaction_id` attribute — the ID the transaction span
would have carried (one per transaction, reserved by its first captured query
span).

Utility statements (DDL, `COPY`, `DO`, ...) are captured via the
`ProcessUtility` hook. Transaction-control statements (`BEGIN`, `COMMIT`,
`SAVEPOINT`, ...) and `CALL traceparent(...)` create no spans. Errors mark
the span's status.

### Metrics

From `pg_stat_database` (per database): `postgresql.backends`, `commits`,
`rollbacks`, `blocks_read`, `tup_returned/fetched/inserted/updated/deleted`,
`conflicts`, `temp_files`, `temp_bytes`, `deadlocks`, `database_size`;
from `pg_stat_activity`: `postgresql.connections` (by state);
from `pg_locks`: `postgresql.locks` (by locktype/mode);
from `pg_stat_checkpointer` / `pg_stat_bgwriter`: checkpoint and buffer
counters; from `pg_stat_replication`: `postgresql.replication_byte_lag`.

### Logs

Log records carry severity (mapped to OTel severity numbers), message,
`code.function.name`, `code.file.path`, `code.line.number`, `process.pid`,
and the trace/span ids of the query being executed when the message was
raised, plus `db.*` attributes.

## Trace-context propagation

A query can join the caller's distributed trace: its span shares the caller's
trace id and has the caller's span as its direct parent, so it shows up nested
under the application's request in Jaeger, OpenObserve, etc.

Inside an explicit transaction block, the propagated context is adopted once
by the transaction span — from the block's *first* statement — and every
statement of the block nests under it, so the whole transaction joins the
caller's trace as one subtree. Later statements of the same block ignore
their own propagated context (trace-context providers should send it on the
first statement, or use the procedure below). Outside of explicit blocks
(autocommit), each statement adopts its own context — and so do statements
inside explicit blocks when `transaction_spans` is off, so they nest directly
under the caller's span.

Two sources mentioned below can attach a W3C `traceparent` to statements.
When both are provided for the same statement, the comment wins and a warning is logged.

### Procedure

A procedure call as the first statement of a transaction:
`CALL traceparent('00-<trace-id>-<parent-span-id>-<flags>')`.
The transaction span adopts the value when it is created by the transaction's
first statement; a later call warns and is ignored (statements no longer
resolve context of their own, so the value would go nowhere). Calling it
outside of a transaction is a no-op and simply logs a warning.

```sql
BEGIN;
CALL traceparent('00-0af7651916cd43dd8448eb8c8defd531-00f067aa0ba902b7-01');
SELECT * FROM users;
COMMIT;
```

The value is cleared at the end of the transaction (commit, abort, or
`PREPARE TRANSACTION`). Providing an invalid `traceparent` is a no-op and an
error will be logged.

### Comment

sqlcommenter-style `key=value` comment:

```sql
SELECT * FROM users /* traceparent='00-0af7651916cd43dd8448eb8c8defd531-00f067aa0ba902b7-01' */;
```

## Development

```sh
cargo test --no-default-features -F pg17   # repo invariants + unit tests + pg_tests (managed PG)
cargo pgrx test pg17                       # same, via cargo pgrx
```

Hook up the hooks to your git config using `git config core.hooksPath .githooks`:
the pre-commit hook runs the whole suite for pg14–pg19 before every commit
(requires a pgrx-managed Postgres per version; bypass with
`git commit --no-verify`), and the post-commit hook
tags a commit `v<version>` when the Cargo version changed (pushing that tag
runs the release workflow).

A stub OTLP receiver (prints whatever arrives on :4319) lives in `tools/otel_receiver.py`
