# postgres-kafka-cdc

> **Work in progress.** This is a learning project, not a production system.
> The pipeline works end to end: Postgres → Debezium → Kafka → TypeScript consumer →
> destination Postgres, with idempotent writes and a live dashboard. End-to-end latency is
> measured at a low, steady load on one machine. See [Status](#status).

A local change-data-capture (CDC) pipeline. It streams row-level changes from one
PostgreSQL database to another in near real time, by reading the source database's
write-ahead log (WAL) rather than polling tables or using triggers.

```mermaid
flowchart LR
    gen["Change generator<br/>(npm run generate)"] --> src[("source-db<br/>Postgres 17<br/>wal_level=logical")]
    src -- "replication slot<br/>debezium_orders" --> dbz["Kafka Connect<br/>+ Debezium Postgres connector"]
    dbz --> kafka[["Kafka 4.3<br/>topic shop.public.orders"]]
    mon["Slot monitor<br/>(npm run slot-monitor)"] -. polls .-> src
    kafka -- "group cdc-dest-orders<br/>commit after each write" --> consumer["TypeScript consumer<br/>(npm run consumer)"]
    consumer -- "LSN-guarded upserts<br/>as cdc_consumer" --> dest[("dest-db<br/>Postgres 17")]
    gen -. append .-> trace[/"logs/trace.jsonl"/]
    mon -. append .-> trace
    consumer -. append .-> trace
    trace -- "tailed every 100 ms" --> dashsrv["Dashboard server<br/>(npm run dashboard-server)<br/>127.0.0.1:8787"]
    dashsrv -- "SSE /events<br/>+ the built page" --> browser["React dashboard<br/>(browser)"]
```

Solid lines carry the data; dotted lines are monitoring and the trace. Every process
appends one JSON line per step of a change to `logs/trace.jsonl`; the dashboard server
streams that file to the browser. While a browser is connected, the server also reads the
connector's status, the slot and the consumer group's offsets every 2 s, the same readings
`npm run verify` uses (not drawn).

![The dashboard during a run of about 4 changes per second: health tiles, latency of the changes committed in the last 60 s, where that time goes, and the latest changes](docs/dashboard.png)

## Status

| Part | State |
|---|---|
| Source Postgres with logical replication, `orders` table | Built |
| Kafka (single node, KRaft mode, no ZooKeeper) | Built |
| Kafka Connect with the Debezium Postgres connector | Built. Registered automatically on `docker compose up`. |
| Snapshot of existing rows, then live inserts/updates/deletes into Kafka | Verified |
| Seeded change generator and shared trace file | Built |
| Replication slot monitor | Built |
| Captured Debezium events as test fixtures | Saved in `fixtures/debezium/` |
| Destination schema with per-row LSN guard and soft deletes | Built |
| Mapping of each Debezium event to one guarded SQL statement | Built. Unit-tested against the fixtures and tested against `dest-db` (replay, out-of-order, delete). |
| Consumer writing to the destination idempotently | Built. Verified with a crash between write and commit, a full replay, Ctrl+C under load and mid-write, and dest-db down. See [Findings](#findings). |
| Per-change trace timelines (`npm run trace`) | Built |
| Convergence check (`npm run verify`) | Built. Checks connector status, slot, consumer lag and a source/destination checksum. Run against a lagging consumer and with Connect and Kafka stopped. |
| Source schema changes (added, defaulted and renamed columns) | Tested by hand. The replica is a declared projection of six columns; see [Findings](#findings). Type changes not tested. |
| CI (typecheck, unit tests, DB tests, Kafka client load, dashboard build) | Built. Doesn't start Kafka or Debezium yet. |
| Latency measurement (`npm run latency`) | Measured: p50 123 ms, p95 196 ms over 300 changes at about 4 per second, on one machine. See [Findings](#findings). |
| Live dashboard (React, Server-Sent Events) | Built. Health, rolling latency and the latest changes. Reconnect tested by killing its server mid-run. See [Findings](#findings). |

## Prerequisites

- Docker with Docker Compose v2
- Node.js 24, for the scripts that run on the host (consumer, generator, slot monitor,
  dashboard server) and to build the dashboard. The version
  is pinned in `.node-version`, which version managers such as fnm or nvm read. Node 24
  rather than the newer Node 26 LTS, because the Kafka client used by the consumer ships
  prebuilt native binaries only up to Node 24 (as of `@confluentinc/kafka-javascript` 1.11.0).
- `curl`. On Windows PowerShell, type `curl.exe`, because plain `curl` is an alias for
  `Invoke-WebRequest` there. Git Bash works as-is.

Free host ports needed: 5433, 5434, 8083, 29092 and 8787 (dashboard); 8080 for the optional
Kafka UI and 5180 for the dashboard's development server.

## Run it

**1. Create your local config.**

```sh
cp .env.example .env
```

`.env` is git-ignored. The defaults are local-only development passwords; change them if
you like. They're only read when the database volumes are first created (see step 2).

**2. Start the stack.**

```sh
docker compose up -d
```

On a fresh volume, the source database runs the scripts in `db/source/init/` once: they
create the `orders` table, the Debezium and monitor roles, and the publication.

Once Kafka Connect is healthy, the one-shot `connect-register` service registers the
Debezium connector from `connect/source-orders.json` and exits. It uses
`PUT /connectors/source-orders/config`, which creates or updates the connector, so it is
safe on every `up`. (`docker compose up --wait` is not used because Compose treats a
container that exits on purpose as a failure.)

The Compose file sets the project name (`name: postgres-kafka-cdc`), so commands and
volume names don't depend on the folder you cloned into. The flip side: a second copy of
the repo on the same machine would share the first copy's volumes. To run a second copy,
pass a project name of its own to every command, e.g. `docker compose -p cdc-copy up -d`.

**3. Check that the connector is running.** Registration happens after Connect's health
check passes, so give it a moment, then:

```sh
curl http://localhost:8083/connectors/source-orders/status
```

Both `connector.state` and `tasks[0].state` should be `RUNNING`. If not, see what the
registration job said: `docker compose logs connect-register`.

On first start, Debezium creates the replication slot `debezium_orders`, takes a
snapshot of the rows already in `orders`, then streams new changes.

**4. Install the Node dependencies.**

```sh
npm install
```

**5. Start the consumer** in a second terminal:

```sh
npm run consumer
```

It joins the consumer group `cdc-dest-orders`. A new group has no committed offset, so it
starts from the beginning of the topic and applies everything Debezium has captured,
printing one line per message (`applied`, `stale, skipped by LSN guard`, or `tombstone`).
Leave it running. Stop it with Ctrl+C: it finishes the message in progress, commits it,
leaves the group and exits. Restarting resumes from the last committed offset.

**6. Start the dashboard** in a third terminal. Optional, but it's the easiest way to watch
the pipeline:

```sh
npm --prefix dashboard install
npm --prefix dashboard run build
npm run dashboard-server
```

The first two commands install the dashboard's own dependencies (React, Vite) and build it
into `dashboard/dist`; run them once per clone and again after changing the dashboard. Then
open <http://127.0.0.1:8787>. The page shows the last 15 minutes of the trace, then each
change as it moves through the pipeline. The latency tiles cover only changes the generator
committed in the last 60 s, so they stay empty until step 7. The server listens on
127.0.0.1 only; stop it with Ctrl+C.

To work on the dashboard itself, run `npm --prefix dashboard run dev` as well and open
<http://localhost:5180>: Vite serves the page with hot reload and forwards `/events` to the
dashboard server, which must be running.

**7. Make some changes** in the first terminal:

```sh
npm run generate -- --count 20 --seed 1 --delay-ms 250
```

The consumer prints each change shortly after its commit, and the dashboard lists it. For
numbers in the latency tiles, keep changes coming for a minute, e.g. `--count 400`.

**8. Check that the destination has caught up:**

```sh
npm run verify
```

It retries every 2 s for up to 30 s and ends with `CONVERGED` (exit code 0) once the
connector and its task are running, the replication slot is active, the consumer has no
lag and both tables have the same rows (count and md5 checksum). Otherwise it prints
`NOT CONVERGED` with each failing check and exits with 1. `--json` prints the result as
JSON for scripts.

To look at the rows yourself, with the default `.env` values:

```sh
docker compose exec source-db psql -U cdc_source -d shop -c "select id, status, amount from orders order by id"
docker compose exec dest-db psql -U cdc_dest -d shop_replica -c "select id, status, amount from orders_live order by id"
```

`orders_live` is a view that hides deleted rows. The `orders` table under it keeps them as
markers (`deleted = true`) together with the LSN of the change that deleted them.

**9. Optional: watch the events in Kafka.** Either read the topic from the start with Kafka's
console consumer:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic shop.public.orders --from-beginning
```

(In Git Bash, prefix that with `MSYS_NO_PATHCONV=1`, otherwise Git Bash rewrites the
`/opt/...` path.)

Or start the optional web UI and browse topics, messages and the connector:

```sh
docker compose --profile tools up -d
```

Then open <http://localhost:8080>. The UI is configured read-only.

**10. Optional: watch the replication slot and the trace.**

```sh
npm run slot-monitor
npm run trace -- --last 5
```

The slot monitor prints the slot's state every 2 seconds and appends it to
`logs/trace.jsonl`; stop it with Ctrl+C. `npm run trace` prints, for each recent change,
when it was committed in the source, processed by Debezium, written to Kafka, received,
applied and committed by the consumer. `npm run latency -- --since <time>` gives percentiles
for the changes generated since then. Start the generator only once the consumer holds its
partition, or the wait for the consumer is counted as latency (see Findings).

**Stop or reset.** `docker compose down` stops everything and keeps the data.
`docker compose down -v` also deletes all volumes, Kafka's included, so the next `up`
starts completely fresh. Avoid resetting *only* the source database volume: Kafka Connect
would keep the connector's saved position, which refers to a replication slot that no
longer exists. Expect the connector's task to fail on start, as it did when the slot was
dropped (see Findings for that run and its recovery).

## What's in it

### Services (`docker-compose.yml`)

| Service | Image | Host port | Purpose |
|---|---|---|---|
| `source-db` | `postgres:17` | 5433 | System of record. `wal_level=logical` makes its WAL decodable into row changes. |
| `dest-db` | `postgres:17` | 5434 | Where the consumer applies changes. Plain Postgres. |
| `kafka` | `apache/kafka:4.3.1` | 29092 | Single broker that also acts as its own KRaft controller. |
| `connect` | `quay.io/debezium/connect:3.7.1.Final` | 8083 | Kafka Connect runtime with Debezium's connector plugins. Stores its configs, offsets and statuses in Kafka topics, not on disk. |
| `connect-register` | same image as `connect` | none | One-shot job: sends the connector config to Connect, then exits. Reuses the Connect image because it already includes `curl`. |
| `kafka-ui` | `ghcr.io/kafbat/kafka-ui:v1.5.0` | 8080 | Optional (`tools` profile). Read-only web UI. |

### Source database roles

Each process logs in with only the access it needs:

| Role | Can | Used by |
|---|---|---|
| owner (`SOURCE_POSTGRES_USER`) | everything; owns the table and the publication | init scripts, the change generator |
| `debezium` | `LOGIN`, `REPLICATION`, `SELECT` on `orders` only | Debezium |
| `cdc_monitor` | member of `pg_monitor` (reads replication views) and `SELECT` on `orders`; can't write | slot monitor, `npm run verify` |

The publication `cdc_publication` (only `public.orders`) is created by the owner, and
Debezium is configured not to create one. Debezium's password is not in the connector
JSON. It's written as `${env:DEBEZIUM_POSTGRES_PASSWORD}` and filled in by Kafka Connect's
environment-variable config provider when the connector starts.

### Destination database roles

| Role | Can | Used by |
|---|---|---|
| owner (`DEST_POSTGRES_USER`) | everything (superuser in the `postgres` image); owns the table and view | init scripts |
| `cdc_consumer` | `SELECT`, `INSERT`, `UPDATE` on `orders`; `SELECT` on `orders_live`. No `DELETE`, `TRUNCATE` or `CREATE` | consumer, `npm run test:db` |

`SELECT` is required, not just convenient: the LSN guard's `WHERE` clauses read columns.
The missing `DELETE` makes soft deletes a rule the database enforces: a hard delete fails
with `permission denied`, and `npm run test:db` checks that it does.

`dest-db` holds two databases with the same schema and the same `cdc_consumer` grants:
`DEST_POSTGRES_DB` (the replica the consumer writes) and `DEST_TEST_POSTGRES_DB` (always
empty, for `npm run test:db`). Both come from the same init scripts in `db/dest/init/`, so
the tests can't drift from the replica's schema or privileges.

### Files

| Path | What it is |
|---|---|
| `connect/source-orders.json` | Debezium connector config: `pgoutput` plugin, `public.orders` only, the pre-created publication, slot `debezium_orders`, topic prefix `shop` (topic `shop.public.orders`), truncates emitted (`skipped.operations: none`), `poll.interval.ms` 100. |
| `db/source/init/` | Source database setup: table and `updated_at` trigger, Debezium role and publication, monitor role. |
| `db/dest/init/` | Destination schema: the `orders` replica with `source_lsn` and `deleted` columns, and the `orders_live` view that hides deleted rows; the consumer's role. |
| `src/generator/` | Seeded generator of inserts, updates and deletes. The same seed on the same starting data gives the same operations. |
| `src/slot-monitor/` | Polls `pg_replication_slots` and records lag and retained WAL in bytes. |
| `src/consumer/index.ts` | The consumer's wiring: config, the `pg` pool, the Kafka client, signal handling and shutdown, fault-injection flags. |
| `src/consumer/processor.ts` | Per-message logic: map, write, then commit. Takes the database query and the offset commit as functions, so its ordering rules are unit-tested with fakes (`processor.test.ts`). |
| `src/consumer/mapping.ts` | Turns one Debezium event into one SQL statement: an LSN-guarded upsert for snapshot reads, inserts and updates, an LSN-guarded soft delete for deletes, nothing for tombstones. Copies only the contract's columns and reports the source columns it ignored. Throws on anything else, including a missing contract column, so the replica never silently diverges. |
| `src/shared/orders-contract.ts` | The replica's contract: the six source columns the destination copies. The consumer's upsert and `npm run verify`'s checksum are both built from it. |
| `src/trace-cli/` | `npm run trace`: joins the trace entries of all processes into one timeline per change (`timeline.ts`, unit-tested). `npm run latency`: percentiles over those timelines (`latency.ts`, unit-tested). |
| `src/scenarios/interleave.ts` | Forces overlapping transactions on the source with two connections (see Findings). |
| `src/verify/` | `npm run verify`: fetches the readings (`readings.ts`, also used by the dashboard server) and applies the pass/fail rules (`checks.ts`, unit-tested). |
| `src/dashboard-server/` | `npm run dashboard-server`: follows `logs/trace.jsonl` by byte offset (`tail.ts`), streams it as Server-Sent Events on `/events` (`sse.ts`), sends status readings every 2 s while a browser is connected, and serves the built dashboard (`static.ts`). Unit-tested. |
| `src/dashboard-state/` | The dashboard's logic, with no Node or React imports: a reducer over the server's messages (`state.ts`) and the view derived from it (`view.ts`): changes of the last 15 minutes, latency over the last 60 s, consumer lag. It builds timelines and percentiles with the same code as `npm run latency`. Unit-tested with the root's tests. |
| `dashboard/` | The Vite + React page, with its own `package.json`: `useDashboard.ts` (the `EventSource`, messages applied in one batch per animation frame) and `App.tsx`. Built into `dashboard/dist` (git-ignored). |
| `src/shared/trace.ts` | Shared trace format: one JSON line per pipeline hop, in `logs/trace.jsonl` (git-ignored). Changes are linked across hops by Postgres transaction id and WAL position (LSN). |
| `fixtures/debezium/` | Real Debezium messages (snapshot read, create, update, delete, tombstone, truncate, and updates after three source schema changes) used as test inputs. `src/consumer/fixtures.test.ts` checks the format assumptions the consumer relies on. |

### npm scripts

| Script | Does |
|---|---|
| `npm run generate -- --count N --seed S --delay-ms D` | Makes N changes to `orders`, one transaction each, and logs each commit to the trace |
| `npm run slot-monitor -- --interval-ms 2000 --slot debezium_orders` | Polls the replication slot until Ctrl+C |
| `npm run consumer` | Reads `shop.public.orders` (group `CONSUMER_GROUP_ID`) and applies each change to `dest-db`, committing the offset after each write. Stops on any error without committing; restart it to resume. Writes `consumer.received`, `dest.applied` (applied or stale) and `consumer.committed` to the trace. Fault injection: `--crash-after-write` exits after the first write, before its commit (crash test); `--slow-write-ms N` pauses N ms (1–9999) after each write, before its commit, so a Ctrl+C lands while a message is in flight (shutdown test). |
| `npm run trace -- --tx T --last N` | Prints per-change timelines from `logs/trace.jsonl`: source commit, Debezium, Kafka record, then each consumer attempt (received, applied or stale, committed). Redeliveries show as further attempts. Changes are told apart by transaction id, LSN and WAL commit time, so ids that repeat after `docker compose down -v` don't merge. Times come from two clocks: Docker's VM (source-db and Kafka Connect, as containers share their kernel's clock) and the host, so a difference across the two includes their offset. |
| `npm run latency -- --since T --until T` | Prints end-to-end latency (count, min, p50, p95, max) for the changes the generator committed in that window (`--until` exclusive; both optional). Two metrics, both from the generator's commit and both on the host clock: *visible*, to the first write that changed the destination row, and *done*, to the first offset commit. Changes without a generator commit (snapshot reads, changes made by hand) are counted, not measured. Also splits each change's first delivery into steps, labelled with the clocks they compare. Percentiles are nearest-rank, so every value is an observed one; below 20 values, p95 is the maximum. |
| `npm run verify -- --timeout-ms 30000 --interval-ms 2000 --json` | Read-only. Polls until the pipeline has converged: connector and task `RUNNING` (Connect REST), slot active, consumer lag 0 on every partition (Kafka admin API), and source `orders` equal to destination `orders_live` (row count and md5). Exit code 0 converged, 1 not converged, 2 bad arguments. Each check reports expected and actual values; a reading that fails (service down) fails its check without stopping the others. A run can last up to about the timeout plus 5 s, because an attempt already started finishes. With `--json`, stdout carries only the result; use `npm run --silent` so npm's banner doesn't precede it. |
| `npm run dashboard-server` | Serves the dashboard on <http://127.0.0.1:8787> until Ctrl+C. `DASHBOARD_PORT` changes the port, but the development server's proxy expects 8787. A new browser gets the last 15 minutes of `logs/trace.jsonl`; a reconnecting one gets the lines after its last event id. Needs `npm --prefix dashboard run build` first for the page; `/events` works without it. |
| `npm --prefix dashboard run build` / `run dev` | Type-checks and builds the page into `dashboard/dist` / serves it with hot reload on port 5180, forwarding `/events` to the dashboard server. |
| `npm run scenario:interleave` | Inserts three rows, then runs two overlapping-transaction cases on the source: one transaction that starts first and commits last, and one that waits for another's row lock. Prints each transaction id; check the result with `npm run verify`. |
| `npm test` | Runs the unit tests (Vitest). No Docker needed. |
| `npm run test:db` | Runs the mapped SQL against the test database on `dest-db` (`DEST_TEST_POSTGRES_DB`), connected as `cdc_consumer` (needs `docker compose up -d dest-db`). Each test runs in a transaction that is rolled back, so the database stays empty; the run refuses to start if it isn't, or if it's pointed at the replica. |
| `npm run check:kafka-client` | Loads the Kafka client's native binding and prints its librdkafka version. Fails if the prebuilt binary is missing or can't be loaded. |
| `npm run typecheck` | Type-checks with `tsc`. Node runs the `.ts` files directly by stripping types, so there is no build step. |

Optional pre-commit hook: `git config core.hooksPath .githooks` makes git run `typecheck`,
`npm test` and the dashboard build (`tsc && vite build`) before each commit
(`.githooks/pre-commit`); it needs `npm --prefix dashboard install` once. It's per clone and
can be skipped with `--no-verify`, so it complements CI rather than replacing it.

CI (`.github/workflows/ci.yml`, GitHub Actions) runs the same checks plus `npm run test:db` and
`npm run check:kafka-client` on every pull request and push to `master`. The tests never
import the Kafka client, so without the load check a missing Linux build of its native
binary would still pass. It starts `dest-db` with `docker compose`, so it
uses the same init scripts as a local run. It doesn't start Kafka, Debezium or the consumer yet.

## Design notes

Short versions for now; fuller explanations will come as the project is finished.

- **Log-based CDC with Debezium.** Changes are read from the WAL after commit, so write
  transactions do no extra work and deletes are captured. Polling can miss deletes and
  changes made between polls; triggers add work to every write.
- **Apache Kafka in KRaft mode.** No ZooKeeper. Apache-licensed images only.
- **`REPLICA IDENTITY FULL`** on `orders`, so update and delete events carry the full old
  row. That's useful for inspection, at the cost of more WAL. The consumer will not rely on it.
- **JSON with embedded schemas**, chosen so events are readable while learning. Avro with a
  schema registry was considered and deferred.
- **`decimal.handling.mode=string`.** Debezium's default (`precise`) sends `numeric` as a
  base64-encoded unscaled integer that every consumer would have to decode. As a string
  (`"146.50"`) it stays exact and Postgres accepts it as-is. Rejected: `double`, which is
  lossy for money.
- **`poll.interval.ms` 100 instead of the 500 ms default.** It cut end-to-end p50 from
  499 to 123 ms and p95 from 811 to 196 ms (see Findings). The cost is more wake-ups while
  idle, which wasn't measured. Rejected: the default, at four times the latency; and lower
  values, which weren't measured.
- **Latency is measured from the generator's commit to the destination write, on one
  clock.** Both ends are host times, so no offset between the host and Docker's VM enters
  the headline number; per-step times across the two clocks are reported separately and
  labelled. The start is taken just after `COMMIT` returns, so it can only understate the
  time from the real commit. Rejected: starting from the WAL commit time, which is on the
  VM's clock.
- **Idempotent writes with a per-row LSN guard.** Each destination row stores the source WAL
  position (`source_lsn`) of the last change applied to it, and every event is one upsert
  that only overwrites if the incoming LSN is newer. A redelivered or replayed event
  changes nothing, whether Kafka redelivered it or Debezium re-sent it after a crash.
  Deletes are soft (`deleted = true`) so the row keeps its LSN and a replayed older event
  can't bring it back. Rejected: plain upsert/delete by primary key, which is what generic
  sink connectors do. It also ends correct after a full in-order replay, but rows briefly
  go backwards (and deleted rows reappear) while the replay runs. The guard compares LSNs
  per row, never across rows: change LSNs in the topic aren't monotonic when transactions
  overlap (see Findings), so a single "highest LSN seen" watermark would drop changes.
- **Own consumer instead of a ready-made sink connector**, because idempotent writes, offset
  commits and tombstone handling are what this project is meant to teach.
- **Commit the offset after every write, never before.** A crash between the two
  redelivers the message (at-least-once), and the LSN guard turns the redelivery into a
  no-op. Committing first would make a crash lose the change instead (at-most-once).
  Rejected for now: batching commits, which costs fewer round trips but widens the
  redelivery window; per-message cost hasn't been measured yet.
- **Any failure stops the consumer without committing.** That covers a failed write, a
  failed commit, and an event the mapping doesn't recognise. Restarting resumes from the
  last committed offset. Rejected: skipping the message or retrying it in place. Skipping
  silently diverges the replica. Retrying in place needs backoff and poison-message
  handling, which this project doesn't have yet.
- **Truncates are emitted, so the consumer stops on them** (`skipped.operations: none`).
  Debezium's default drops `TRUNCATE` before it reaches Kafka, which silently leaves the
  destination with rows the source no longer has (see Findings). Emitted, it arrives as an
  `op: "t"` event that the mapping doesn't handle, so the consumer stops and someone has to
  repair the destination. Rejected: applying the truncate to the destination automatically,
  which would let one statement on the source wipe the replica, deleted-row markers
  included; and keeping the default, which leaves only `npm run verify`'s checksum to notice.
- **The destination is a declared projection of `orders`, not a copy.** The six columns in
  `src/shared/orders-contract.ts` are the contract; the consumer's upsert and
  `npm run verify`'s checksum are both built from that list. A column added to the source
  later is ignored, and the consumer logs each new set of ignored columns once
  (`source columns outside the contract, not copied: notes, priority`). A contract column
  missing from an event stops the consumer. Rejected: stopping on any unknown column, which
  turns every additive migration on the source into an outage of the replica; and adding
  the column to the destination automatically, which needs `ALTER TABLE` rights for the
  consumer and still leaves existing rows without the value (see Findings).
- **The message handler never throws.** When the Kafka client's handler throws, the client
  queues a seek back to that message, and that seek can run after shutdown has started
  (see Findings). The handler instead records the failure and the process exits.
- **KIP-848 consumer group protocol** (`group.protocol=consumer`). The broker assigns
  partitions and tracks liveness, so session timeout and heartbeat are broker settings
  (`group.consumer.session.timeout.ms`, 45 s by default) and aren't set in the client.
- **`@confluentinc/kafka-javascript`** (librdkafka wrapped as a native add-on) as the Kafka
  client. Rejected: KafkaJS, which is no longer maintained. The cost is the native binary,
  which is why Node is pinned to 24.

The dashboard:

- **It reads the trace file, not a metrics system.** Every process already appends one JSON
  line per step of a change to `logs/trace.jsonl`, so the dashboard server only has to follow
  that file. Rejected: OpenTelemetry with Jaeger, or Prometheus with Grafana, which is what a
  production system would use, but each adds services and configuration for one page; and a
  trace topic in Kafka, Postgres `LISTEN/NOTIFY` or a second consumer group, which all add
  moving parts to the pipeline being watched.
- **A thin server, the logic in the browser.** The server relays trace lines and status
  readings; the browser joins them into changes and computes the percentiles, with the
  same modules as `npm run latency` and `npm run verify` (`src/dashboard-state/` imports
  them, and has no Node or React imports so the page can bundle it). So the tiles and the
  CLI can't disagree on what latency or consumer lag means. Rejected: computing the view on
  the server, which would duplicate that logic or make the server stateful per browser.
- **Server-Sent Events with byte offsets as event ids.** Each event's id is the file offset
  just past its line. A reconnecting browser sends it back as `Last-Event-ID`, and the server
  sends exactly the lines after it (see Findings). The server checks that the offset is the
  start of a line before trusting it. SSE rather than WebSockets because the data flows one
  way and the browser's `EventSource` already reconnects and sends `Last-Event-ID`.
- **The server reads the file synchronously, on purpose.** A new browser's catch-up reads up
  to exactly where the follower has got, and the browser joins the broadcast in the same
  turn of the event loop, so no line can be appended in between, lost or sent twice. Async
  reads would open that gap. Static files are read asynchronously, since their order
  doesn't matter.
- **Hand-written static serving.** About 30 lines with `node:fs` and `node:path`: decode the
  path, resolve it under `dashboard/dist`, and refuse it if the result is outside; only
  whitelisted extensions; hashed `assets/` files cached as immutable, `index.html`
  revalidated. Rejected: `serve-static`, a dependency for 30 lines; and cleaning `..` out of
  the string instead of checking the resolved path, which misses encoded separators (see
  Findings).
- **One origin in production, Vite's proxy in development.** The dashboard server serves the
  built page and `/events` on :8787, so there's no CORS. During development, Vite serves the
  page on :5180 and forwards `/events`; its proxy drops the browser's connection on an error
  instead of answering 502, which would make `EventSource` give up for good (see Findings).
- **Status readings only while someone is watching**, every 2 s, without `verify`'s checksum,
  which hashes both tables.
- **127.0.0.1 only, no authentication.** The trace contains row keys and timings.
- **The dashboard build runs in the pre-commit hook and in CI.** The dashboard has its own
  TypeScript config (browser types, no Node types), so the root typecheck doesn't cover it:
  a `process.env` in a shared module passed the root typecheck and all unit tests and failed
  only the dashboard's `tsc`. Rejected: CI only, which finds such errors after pushing; the
  build adds about 2 s to the hook.

## Findings

Everything below was observed on this stack (Docker Desktop on Windows 11). Times are
single runs, not benchmarks, except the latency percentiles, which are 3 runs of 100
changes per setting. Times come from two clocks: Docker's VM, which source-db and Kafka
Connect share as containers, and the host. A time between the two includes their offset.

**A crash between write and commit is harmless.** With `--crash-after-write`, the
consumer wrote offset 45 and exited before committing it. On restart, Kafka redelivered
offset 45. The guard skipped it as stale (0 rows changed), and 46–47 applied. Source and
destination checksums matched afterwards.

**A crashed consumer blocks its partition for about 45 s; a clean exit doesn't.** After
the crash above, the restarted consumer got no messages for about 45 s, until the broker
dropped the dead member (`group.consumer.session.timeout.ms=45000`, the broker default).
After Ctrl+C under load (30 changes, 200 ms apart), the broker logged "left the consumer
group" 0.44 s after the last commit. The restarted consumer received the next offset 16 ms
after joining. Offsets 48–82 were each received exactly once: 30 applied, 5 tombstones,
0 stale.

**Ctrl+C waits for the message in flight.** With `--slow-write-ms 3000`, Ctrl+C arrived
while offset 87 was written but not committed. The consumer logged `stopping (SIGINT),
waiting for offset 87 to finish`, committed it 3.0 s after the write, and left the group;
the broker logged the leave 4 ms after that commit. The restart began at offset 88, with no
stale redelivery.

**Throwing from the message handler hung the consumer.** In an early version, a write
failed while `dest-db` was stopped and the handler threw. The client's queued seek-back then
ran after `disconnect()` had started, failed with "Assignment can only be called while
connected", and left the process hung. The handler now never throws (see Design notes).
With `dest-db` down, the consumer now logs the failure, commits nothing, and exits.

**Snapshot rows all share one LSN.** The six rows Debezium read in its initial snapshot
(offsets 0–5) all carry `lsn=26819432` and `txId=773`, the snapshot's own position. A
pipeline-wide "skip anything not newer than the last LSN applied" check would have dropped
five of them. The per-row guard compares each row only with its own last LSN, so equal LSNs
across rows don't matter.

**A full replay converges.** After the destination volume was rebuilt, the consumer group
was reset to the earliest offset. The consumer replayed 48 messages in about 12 s (46
applied, 2 tombstones), and the checksums matched, delete markers included.

**Most of the latency is Debezium's polling interval.** The generator committed one
change every ~217 ms, but the consumer received them in bursts about 10 ms apart. The trace
shows which hop groups them. Debezium's own timestamps (`ts_ms`) were already grouped about
510 ms apart, while the WAL commit times weren't. That matches Debezium's
`poll.interval.ms` (default 500 ms; not set at the time). The Kafka producer in Connect has
`linger.ms = 5`, too small to matter. Same load (30 changes) with the interval set
temporarily to 100 ms:

| `poll.interval.ms` | WAL commit → Debezium | Debezium → Kafka record | WAL commit → Kafka record |
|---|---|---|---|
| 500 (default) | 4–491 ms | 206–324 ms | median 532 ms (210–780) |
| 100 | 11–100 ms | 2–102 ms | median 113 ms (26–185) |

Both delays shrank with the setting. That fits two stages that each wait up to the poll
interval when idle; that's an inference from the numbers, not from Debezium's code. The
percentiles below, over 300 changes per setting, fit it too, and the connector now uses
100 ms.

**End-to-end latency: p50 123 ms, p95 196 ms at `poll.interval.ms` 100.** Measured with
`npm run latency` over 3 runs of 100 changes per setting (`npm run generate -- --count 100
--delay-ms 237`, seeds 1–3; one change every ~249 ms, about 4 per second). The consumer
was started first and held its partition before each run started. Every run reported
`CONVERGED`, and no change was delivered twice. *Visible* runs from the generator's commit
to the first write that changed the destination row, on the host clock (ms):

| `poll.interval.ms` | n | min | p50 | p95 | max | p50 of each run |
|---|---|---|---|---|---|---|
| 500 (default) | 300 | 75 | 499 | 811 | 1002 | 547, 499, 482 |
| 100 | 300 | 27 | 123 | 196 | 225 | 122, 111, 124 |

*Done* (the offset commit) was within 1 ms of *visible* at every percentile. Where the
time goes, at 100 ms (500 ms in brackets), each change's first delivery:

| Step | Clocks | p50 | p95 | max |
|---|---|---|---|---|
| WAL commit → Debezium | VM | 47 (252) | 98 (484) | 103 (502) |
| Debezium → Kafka record | VM | 53 (227) | 98 (481) | 102 (502) |
| Kafka record → consumer received | VM → host | 16 (21) | 25 (31) | 58 (59) |
| consumer received → written | host | 4 (2) | 12 (5) | 24 (31) |
| written → offset committed | host | 1 (0) | 1 (1) | 1 (1) |

Both Debezium steps end just above the poll interval at both settings, and they are most
of the latency even at 100 ms. The consumer's steps barely changed. Two things the numbers
don't explain: at 500 ms the Debezium → Kafka step varied between runs (p50 339, 152 and
167 ms; p95 486, 487 and 302 ms), and run 3, where it was shortest, also had the lowest
end-to-end p95 (730 ms against 957 and 978); and the cost of the lower interval (more
wake-ups while idle) wasn't measured.

**A late consumer looks like pipeline latency.** Re-reading the trace of an earlier
30-change run at 500 ms with `npm run latency` gave a p95 of 26.7 s, almost all of it in
Kafka record → consumer received (p95 26,330 ms): the consumer received those changes
about 26 s after they reached Kafka. Why wasn't recorded at the time; a consumer started
after the run, or waiting for a previous member's session to expire, would both look like
this. The per-step split shows where the time went; the end-to-end number alone doesn't.
The runs above were started only after `kafka-consumer-groups.sh --describe --members`
showed the consumer holding the partition. From the traces of that run and its 100 ms
counterpart, the same tool reproduced the per-step ranges in the previous finding's table
(4–491 and 206–324 ms; 11–100 and 2–102 ms).

**Connect's status API said RUNNING through a database outage.** During
`docker compose restart source-db`, Debezium lost its replication connection, logged
"Retry 1 of unlimited retries", and restarted itself after a 10 s backoff. The replication
slot's positions were unchanged. Throughout, `GET /connectors/source-orders/status`
reported the connector and task as `RUNNING`, so it can't serve as a health check. The slot
monitor kept running, reported `the database system is shutting down` while Postgres
stopped, then the slot as `INACTIVE` for 9 s until Debezium reconnected. With Kafka stopped,
the status also stayed `RUNNING`. After Kafka started again, the pipeline converged without
restarting Connect.

**Overlapping transactions reach Kafka in commit order, so LSNs in the topic go
backwards.** `npm run scenario:interleave` started T1 (tx 904) with an update of row A,
then ran and committed T2 (tx 905) on row B, then had T1 update row C and commit. The topic
holds T2's change first (offset 147, LSN 26992736), then T1's change to A (offset 148, LSN
26992472, lower). The consumer applied both, because each is compared only with its own
row's last LSN. Replaying the same eight events through a single "highest LSN seen"
watermark would have skipped offset 148. In the same-row case, T4 (tx 907) blocked on T3's
row lock (`pg_stat_activity` showed `wait_event_type = Lock`) until T3 committed; its
change got the higher LSN, and its after-image carried both T3's status and its own amount,
because in READ COMMITTED the blocked `UPDATE` re-reads the committed row. Every event was
applied, none stale, and `npm run verify` converged. Debezium's `source.sequence` field
(`[lastCommitLsn, lsn]`) did increase across all eight events: its first element was the
commit LSN of the previous transaction in the stream each time. That reading of the field
comes from these events, not from Debezium's code.

**A lost replication slot stops Debezium; it doesn't skip silently.** With Connect stopped
and its stored offset at LSN `0/19BE3B8` (tx 907), the source got an update (tx 908), the
slot was dropped, and an insert and a delete followed (txs 909, 910). On start, the task
logged `Last recorded offset is no longer available on the server` and failed with
`Reconfigure the connector to use a snapshot mode when needed`. The same happened after
creating the slot again by hand (restart LSN `0/19BEC68`, newer than the stored offset),
even though the same startup logged `Using offset mismatch strategy 'no_validation': …
Slot recreation is not detected`. In both cases Connect reported the connector `RUNNING`
and only the task `FAILED`.

**A new snapshot repaired updates and inserts, not the delete.** Recovery: stop the
connector, drop the hand-made slot, `DELETE /connectors/source-orders/offsets`, resume.
Debezium found no offsets, created the slot itself and snapshotted the 3 remaining rows as
`op: "r"` events, all at LSN 26995928. The consumer applied them, but `npm run verify` still
failed: source 3 rows, destination 4. Row 59, deleted during the gap, kept its old LSN
(26993024) because a snapshot only sends rows that exist. Any live destination row older
than the snapshot LSN must therefore have been deleted in the source; soft-deleting those
(1 row) made `verify` report `CONVERGED`, and a later update streamed through normally.

**By default, a TRUNCATE vanishes without a trace.** With Debezium's default
`skipped.operations` (`t`), `TRUNCATE orders` on a 42-row source wrote nothing to Kafka
(end offset stayed 137) and Connect logged nothing about it. The publication did send it
(`pubtruncate` is true). `npm run verify` reported connector, slot and consumer lag (0) as
fine, and only the checksum failed: source 0 rows, destination 42.

**The skipped truncate came back after a config change.** Switching the connector to
`skipped.operations: none` restarted its task, which resumed streaming from LSN
`0/19AEEF8`: the last change it had emitted (tx 894), not the truncate after it. Skipped
events emit no record, so they don't advance Connect's stored offset. The task decoded the
truncate again and, under the new setting, wrote it to Kafka (offset 137, tx 896), 39 s
after it happened. That only worked because nothing else had changed since; any emitted
change after the truncate would have moved the offset past it.

**With truncates emitted, the consumer stops and an operator repairs.** The `op: "t"`
event has a null key and no row images. The consumer failed on it with `UnmappableEventError:
unsupported op "t"`, committed nothing and exited with code 1; a second run stopped at the
same offset. A fresh truncate behaved the same: 5 changes applied (offsets 138–142), the
truncate written to Kafka within 2 s as offset 143, and the consumer stopped there.
`npm run verify` showed lag 1. The repair was two manual steps: `TRUNCATE orders` on the
destination as its owner (the consumer's role can't), then moving the group past the event
with `kafka-consumer-groups.sh --reset-offsets --to-offset 144`. After that, `verify`
reported `CONVERGED`.

**A source schema change reaches Kafka with the next row change, not with the `ALTER`.**
`ALTER TABLE orders ADD COLUMN notes text` wrote nothing to Kafka (end offset stayed 156)
and the connector and task stayed `RUNNING`. The next update (tx 914, offset 156) carried
`notes` in both row images and in the embedded schema (`string`, `optional: true`), with
`before.notes` as `null`. `ADD COLUMN priority int NOT NULL DEFAULT 0` also wrote nothing,
although all 3 rows now read `priority = 0`: Postgres 17 stored the default once
(`pg_attribute.atthasmissing = t`, `attmissingval = {0}`) instead of rewriting the rows. Only
the next row to change carried it (tx 916, offset 157: `int32`, `optional: false`,
`default: 0`), and its `before.priority` was `0` although that row was written before the
column existed. Whether Postgres or Debezium filled in that `0` wasn't determined. The
embedded schema also carries column defaults: `"default": "pending"` for `status`, and for
the `now()` timestamps a placeholder, `"1970-01-01T00:00:00.000000Z"`. A destination that
copied a new column would still need a backfill for rows that don't change.

**Before the contract was declared, an added column was lost without a signal.** The
consumer applied the `notes` event (`→ applied; committed 157`), the destination had no
such column, and `npm run verify` reported `CONVERGED` (both 3 rows, md5 `8b10ed2d…`)
because its checksum only compared the six columns it knew. The consumer logged nothing
about it, and Connect's log (INFO level) had only its routine `1 records sent` line for that
change. Now both use the declared contract, and the consumer logs the ignored columns: in a
later run, the first event with them (offset 160) logged `source columns outside the
contract, not copied: notes, priority` and the next (offset 161) logged nothing new.
Dropping both columns from the source later also wrote nothing to Kafka; the next update
(tx 924, offset 162) carried only the six contract columns, the consumer applied it without
a log line, and `verify` reported `CONVERGED`.

**A renamed column became a poison message.** `RENAME COLUMN amount TO total` wrote nothing
to Kafka. The next update (tx 918, offset 158) carried `total` in both images. The consumer
stopped with `UnmappableEventError: after.amount: expected string, got undefined`, committed
nothing and exited with code 1; `npm run verify` showed lag 1 and couldn't read the source
checksum (`column "amount" does not exist`). Renaming the column back didn't help: the event
was already in the topic, and the next run stopped at offset 158 again. The repair was to
move the group past it (`--reset-offsets --to-offset 159`) and then change the row again
(tx 920, offset 159), so a full, newer row image replaced the skipped one; `verify` then
reported `CONVERGED`. That repair only works because the skipped event was an update; a
skipped delete can't be resent this way.

**After a Connect restart, the connector is missing for a moment.** `npm run verify` polled
every 2 s during `docker compose start connect`. Until 22 s every request failed (`fetch
failed`; that run didn't yet print the cause); at 24.6 s it answered `404` for `source-orders`, because the worker hadn't yet
read the connector configs back from its Kafka topic; at 26.7 s everything passed again,
the slot active once more. So a 404 right after a restart doesn't mean the connector is
gone.

**The Kafka client crashed while the broker was starting.** Started within seconds of
`docker compose start kafka`, the first version of `npm run verify` died with a segfault
(exit code 139, no output). A script with only the admin calls narrowed it down: while
the broker is starting, the port accepts connections and closes them immediately
(`POLLHUP` in the client's debug log), and `fetchTopicOffsets` returned offset `-1` after
about 4 s instead of failing. Calling `fetchOffsets` right after that crashed the process
in 5 of 5 runs; calling `fetchOffsets` alone in the same window didn't crash in 2 runs, and
with Kafka stopped it failed cleanly with `Local: Timed out`. `verify` now treats a `-1`
end offset as "broker not ready" and doesn't call `fetchOffsets` after it; 3 of 3 runs then
converged on their second attempt, 6.3 to 6.7 s after the start. The cause inside the
client's native code wasn't found.

**The slot's lag trails delivery by up to a minute.** In a fresh stack, after 20 changes
had all reached the consumer, the slot still showed 300,192 bytes of lag. It dropped to
1,176 bytes when Connect logged "Committing offsets for 20 acknowledged messages".
Debezium confirms a position to Postgres only when Connect saves its offsets, which it does
every 60 s by default. So a nonzero slot lag doesn't mean events are stuck.

**A reconnecting dashboard got exactly the lines it missed.** With the browser on the built
page at :8787 and the generator making 120 changes 250 ms apart, the dashboard server was
killed and started again 10.7 s later. The browser, retrying every 2 s, reconnected 1.4 s
after the restart and was sent `resume from byte 1542000, 192 lines`. Byte 1,541,999 of the
file is a newline, so the offset was a line start, and all 192 lines were timestamped
between the kill and the reconnect: exactly the gap. The page showed `reconnecting` in amber,
then `live` again, listed "newest 100 of 120" changes with none twice, and `npm run verify`
converged (409 rows, equal checksums).

**Vite's development proxy hid a dead server.** Killing the dashboard server mid-stream left
the browser's connection through the proxy open with nothing behind it: `curl` through the
proxy hung until its own 15 s timeout (exit code 28), and the browser never reconnected.
With the server down, the proxy answered `502`, which makes `EventSource` stop retrying for
good. The proxy now drops the browser's connection on any error: the same `curl` ended at
3.5 s (exit code 18, transfer closed), and with the server down it got an empty reply (exit
code 52), which `EventSource` treats as a network error and retries.

**The URL parser stops `..`, but not encoded separators or drive letters.** With the
check that the resolved path stays inside `dashboard/dist` removed, these requests resolved
outside it: `/assets/..%2f..%2f..%2f` and `/..%5c..%5c` (`%2f` and `%5c` only become `/`
and `\` after decoding), and `/C:/Windows/x.json` and `/%43:%2fWindows%2fx.json`, which
Node's `resolve()` on Windows treats as absolute paths. Node's URL parser had already
normalised `..`, `%2e%2e`, `.%2e` and literal backslashes before the server saw them. With the
check in place, all of them are refused.

**Matching each change to its generator commit needed an index.** The first version
compared every change with every generator commit. On a synthetic trace of 3,600 changes
(15 minutes at about 4 per second, the dashboard's full window), building the view took a
median of 197 ms; looking commits up by transaction id brought it to 8.5 ms. A test written
for the change (two quick updates of one row, where the commit closest in time belongs to
the other transaction) showed that matching by time alone could pick the wrong commit;
every earlier test still passed without the transaction id rule.

**A new browser's catch-up is fast at this size.** The server reads the whole trace file to
find where the 15-minute window starts. In the run behind the screenshot above, a browser
that connected with 7,536 lines in its window was sent them in 103.6 ms (server's own log).
That's one observation; the file was a few MB and is never rotated, so this grows with it.

## Known limitations

These are the ones found so far; more will be added as the project grows.

- **Single Kafka broker, replication factor 1.** Losing the broker's volume loses the data.
  Fine locally, not durable.
- **At-least-once delivery, twice.** Kafka Connect saves Debezium's position every 60
  seconds, so a Connect crash can resend up to about a minute of events. The consumer
  commits after each write, so a consumer crash resends one message. Both are absorbed by
  the LSN guard; nothing gives exactly-once.
- **Stopping on failure means a person restarts the consumer.** It runs on the host with
  no supervisor or restart policy, so after a failure it stays down until it's restarted.
  A crash also blocks the partition for about 45 s (see Findings).
- **Per-message commits haven't been measured** for throughput; the largest runs so far
  are 100 changes at about 4 per second.
- **The latency figures are for one setup and one load.** One machine (Docker Desktop on
  Windows 11), one partition, one writer making about 4 changes per second, 300 changes per
  setting. They say nothing about throughput or latency under load, and with nearest-rank
  over 300 values only 15 lie above p95. The offset between the host and Docker's VM
  wasn't measured, so the VM → host step (never below 8 ms) includes an unknown offset;
  the headline numbers don't, since both their ends are on the host.
- **On Windows, only Ctrl+C in a real console shuts down cleanly.** `SIGTERM` sent from Git
  Bash or `Stop-Process` ends the process immediately, like a crash. In PowerShell the prompt
  can come back before the consumer has finished its shutdown output. The consumer still
  finishes; its last lines just print over the prompt.
- **A quiet table makes Postgres keep WAL.** Debezium only confirms positions of changes it
  streams, and heartbeats (`heartbeat.interval.ms`) are off by default. So WAL written for
  other reasons (checkpoints, other tables) isn't released until the next change to `orders`.
  The idle lag stayed between 280 and 720 bytes here. That's an inference from the slot
  monitor's readings; Debezium's code hasn't been checked.
- **The pre-commit hook checks the working tree**, not the staged snapshot, so unstaged
  edits can make it pass or fail. CI checks the actual commit.
- **CI loads the Kafka client but never connects it to a broker**, so a binary that loads
  but misbehaves on Linux wouldn't fail CI.
- **`npm install` reports a high-severity advisory in `tar`.** The Kafka client
  (`@confluentinc/kafka-javascript` 1.11.0) and its `@mapbox/node-pre-gyp` depend on `tar`
  `^7`, and every 7.x release is affected (17 advisories, most about crafted archives
  escaping the extraction directory). The first clean version is `tar` 8.0.2. `npm audit fix`
  only moves to the newest 7.x, which fixes none of them, so the lockfile keeps 7.5.23.
  Forcing `tar` 8 with an npm `overrides` entry was rejected: it would break the client's
  declared range, for a library that, judging by where it sits in the dependency tree,
  only unpacks the client's own binary at install time. To revisit when the client allows
  `tar` 8.
- **`npm run verify` avoids a client crash it doesn't understand.** It skips the call
  sequence that crashed (see Findings), but other sequences might crash too. Running the
  Kafka reading in a child process would turn any crash into a failed check; that hasn't
  been done.
- **`npm run verify` compares the current rows only.** A matching checksum says the
  destination ended up right, not that every intermediate state was right. It only covers
  the contract's columns of `orders`, and it can't converge while changes keep arriving.
- **Copying a new source column takes three manual steps.** Add it to the destination
  schema, add it to the contract, and backfill: existing rows only carry the column when
  they next change (see Findings), so a re-snapshot or a touch of every row is needed. Until
  then the consumer's log line is the only signal that a column isn't copied.
- **A breaking source change stops the pipeline after the fact.** Renaming a contract column
  put an event the consumer can't map into the topic, and fixing the source didn't remove it.
  Dropping one should do the same (the field goes missing the same way), but wasn't tested.
  Changes have to be made expand-then-contract: add the new column, move the consumer to it,
  drop the old one last. With JSON and no schema registry, nothing checks compatibility before
  an event is written; a registry with a compatibility rule is the usual place for that check
  and hasn't been tried here. Column type changes haven't been tested.
- **Large messages.** Every message carries its full schema. In the saved `create` fixture
  the schema takes 2,912 bytes and the row data 613 bytes (compact JSON).
- **Snapshot events can't be traced to the transaction that wrote the row.** Their
  `source.txId` is the snapshot's own transaction.
- **One task per connector.** A Postgres replication slot is a single ordered stream, so the
  Debezium Postgres connector can't spread one slot's work across tasks.
- **A stopped or broken connector makes Postgres keep WAL.** `max_slot_wal_keep_size` is left
  at its default (unlimited), so a dead slot could eventually fill the disk.
- **Losing the replication slot needs an operator.** Debezium stops instead of skipping
  (see Findings), and recovery is manual: stop the connector, delete its offsets through
  Connect's REST API, resume it to take a new snapshot, then soft-delete destination rows the
  snapshot didn't cover. `snapshot.mode=when_needed` would re-snapshot automatically; it's
  not used because a snapshot can't carry deletes, so the automatic repair would be
  incomplete without anyone being told.
- **What `no_validation` leaves unchecked isn't known.** Debezium logs that this default
  offset-mismatch strategy doesn't detect slot recreation, yet a recreated slot was detected
  here. The strategy isn't listed by Connect's config validation endpoint, and Debezium's
  code hasn't been read, so other mismatch cases may still go unnoticed.
- **A source TRUNCATE needs a manual repair.** The consumer stops on it by design. Someone
  has to truncate the destination's `orders` (as its owner) and reset the group past that
  offset with `kafka-consumer-groups.sh --reset-offsets --to-offset <next>` while the
  consumer is stopped. There's no tooling for it, and a missed step leaves the replica
  diverged or the consumer stuck. `npm run verify` shows which.
- **Deleted rows are never purged** from the destination; they stay as markers
  (`deleted = true`). A real system would purge markers older than any possible replay.
- **The LSN guard assumes source LSNs only grow.** If the source database were rebuilt from
  scratch, its new, lower LSNs would make every event look stale and be skipped. A rebuilt
  source needs a rebuilt destination (`docker compose down -v` resets both).
- **The topic has one partition.** That keeps all changes in
  commit order, but a second consumer in the same group would sit idle.
- **Concurrency is tested with one forced scenario, not under load.** The generator runs
  one transaction at a time; `npm run scenario:interleave` covers two specific overlaps
  (different rows, same row) with two connections. Many concurrent writers haven't been run.
- **The dashboard is a local tool, not monitoring.** It listens on 127.0.0.1 with no
  authentication, shows only what the processes on this machine write to the trace file, and
  keeps nothing beyond the last 15 minutes in the browser. A production system would export
  metrics and traces (OpenTelemetry, Prometheus, Grafana) and alert on them.
- **The dashboard doesn't show errors.** A consumer that stopped on a poison message shows up
  as consumer lag that doesn't go down; the reason is only in the consumer's terminal.
- **No backpressure.** The server ignores `res.write`'s return value, so a browser that reads
  slower than lines arrive makes Node buffer the difference. At these rates that's a few KB;
  under load nothing would limit it.
- **A connection that dies silently isn't detected.** The server sends a comment every 15 s,
  but `EventSource` doesn't expose comments to the page, so if the network drops without
  closing the connection, the page keeps showing `live`. Not tested. A named `ping` event
  with a client-side timeout would catch it.
- **The page needs its server.** While the dashboard server is down, an open page keeps
  retrying and resumes when it's back, but a reload fails.
- **The server detects a rewritten trace file only if it got shorter.** It then starts again
  from byte 0. A file replaced by a longer one would be read on from the old offset,
  possibly mid-line. Not tested.
- **The trace file is never rotated.** It holds every run, and a new browser's catch-up reads
  it whole (see Findings).
- **The latency tiles use the browser's clock** for "the last 60 s", which is the host clock
  only because the page is served on 127.0.0.1.

## License

[MIT](LICENSE)
