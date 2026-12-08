# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.69] - 2026-12-08

### Added

- **Run Detail shows a server-rendered execution DAG, queue vs execution timing bar, correlated Logs link, and one-click Run Replay (#1048).** `/console/runs/<id>` now draws parallel workflow branches and step durations as an iterative layered SVG graph where clicking any node jumps to its timeline row. A timing bar splits queue wait from step execution using `first_step_started_at`, and `POST /console/runs/{id}/replay` lets operators replay any terminal run with original or edited JSON input (`409` on active runs, `405` in read-only mode, logged under `run.replay`).

- **DLQ rows support bulk selection and typed-confirm bulk Retry and Discard (#1049).** Selecting rows on `/console/dlq` reveals a bulk action bar wired through the existing typed-confirm modal (`RETRY`/`DISCARD`) with CSRF and read-only enforcement.

- **Engine log rows correlate directly to runs, workflows, steps, and structured attributes (#1049).** `/console/logs` and `/console/sse/logs` extract `run_id`, `workflow`, and `step_id` into percent-escaped clickable links, expose remaining attributes in a collapsible `<details>` block, and include them in search and JSON export.

### Changed

- **Console visual system and navigation shell consolidated into a triage workbench (#1046, #1047).** Replaced neon accents, decorative status pills, and body-wide monospace with neutral light/dark surfaces, proportional IBM Plex Sans with `tabular-nums`, and IBM Plex Mono reserved for IDs, subjects, code, and JSON. Reduced the sidebar from 20 items to 10 destinations across `Operate`, `Build`, and `System`, added a visible `Cmd+K` search trigger, moved sibling views into horizontal workspace sub-tabs, and separated Metrics chart series colors.

- **DLQ row actions fit on a single horizontal line (#1049).** Ordered `Inspect`, `Retry`, and physically separated `Discard` inline so rows stay compact (~52px) without horizontal clipping at 1440px.

- **Dependencies updated (#1040, #1041, #1042).** Bumped `github.com/mark3labs/mcp-go`, the OpenTelemetry Go modules, and `github.com/nats-io/nkeys`.

### Fixed

- **Filtered `/console/runs` views are no longer overwritten by the live SSE stream (#1046).** `serveSSERuns` now respects `workflow`, `status`, and `id` query filters and skips initial KV history replay when filters or `page > 1` are active; the two conflicting filter forms were merged into one URL-synced bar.

- **Destructive console controls consistently use the shared confirmation dialog (#1046).** Replaced native `window.confirm()` on Run Cancel and gated Logs `Clear` behind the shared modal. Restored hidden Dashboard KPI units, fixed log message truncation, and fixed the Trace Detail header collision.

- **JSON Schema `"integer"` validation accepts whole JSON numbers (#1049).** `dag.ValidateSchema` previously rejected every `"integer"` field because `encoding/json` decodes numbers as `float64` (`"number"`). Whole finite `float64` values now pass `"integer"` while fractional floats, strings, and booleans still fail, unblocking `dagnats demo seed --rich`.

## [0.0.68] - 2026-11-27

### Added

- **A `jobs:` spec can cancel superseded runs with `concurrency:` (#1031).** `concurrency: {group: ${{ github.ref }}, cancel-in-progress: true}` compiles to the workflow's singleton in `cancel` mode, keyed on the run input's `github.ref`. A newer run for a ref cancels the older one, and its queued jobs are never handed out, so a one-slot runner gets the current tip instead of superseded work. `${{ github.workflow }}-${{ github.ref }}` is accepted as is, and a plain group name serializes the whole workflow. `cancel-in-progress: false`, other expressions and secrets are diagnostics. A workflow outside `jobs:` gets the same result with `singleton: {mode: cancel, key: <input path>}`.

- **A run records when its first step started (#1032).** `first_step_started_at` on the run snapshot (`GET /runs/{id}`, `runs.get`) is set by the run's first accepted `step.started`, so a client can show the wait for a worker apart from the running time.

### Changed

- **A worker token refused for its scope gets a JSON 403 naming that scope (#1026).** Poll and connect answered a task type or worker group outside the token's scope with a plain-text sentence, so a caller fronting the bridge had to parse English to tell a runner which group its token belongs to. The body is now `{"error", "code", "requested", "token_task_types", "token_worker_groups"}`, with `code` `task_type_not_allowed` or `worker_group_not_allowed` and the same sentence in `error`. A client that showed the body as text now shows this JSON; the TypeScript SDK's error already exposes `code`. An unknown or revoked token still gets the bare 401.

### Fixed

- **`dagnats clean` no longer purges agent journal records a running step still needs (#1030).** `AGENT_JOURNAL` is in the `runs` category, and `--older-than`, the `--max-keep` ceiling, `--keep` and `--before-seq` purged it like any other stream, ignoring the protected floor its writer publishes (`dagnats.protected_floor`). A long agent step whose records were older than the cutoff could lose ones it still had to read. Each of those purges now stops at the floor, and with a missing or stale floor the journal is skipped with an `info:` line, the same contract archivers keep. `natsutil.ProtectedFloorOf` is that contract's one reader. A plain `clean` with no bound remains a full reset.

- **A `jobs:` workflow no longer counts queue time against `timeout-minutes` (#1032).** The compiled workflow carried a run timeout, the sum of its jobs' limits, and the engine starts a run's deadline when the run is created. A job that waited for a worker lost that wait from its limit, and the run was cancelled by the first event after the deadline, even its job's own completion. On a one-runner repository the second of two queued runs was cancelled at 36 minutes with no failing step. A `jobs:` workflow now has no run deadline: each job's `timeout-minutes` is its step timeout, enforced from the moment a worker starts the job, as in GitHub Actions. Queue time is not limited. Workflows compiled from a checks spec, and other workflows with a `timeout`, are unchanged.

- **`dagnats config show` no longer prints secrets.** `--json` printed the cluster auth token (`nats_cluster_auth_token`) in plain text, and both forms printed a password embedded in a leaf remote URL. Both now show `REDACTED`, with the rest of the URL intact. Secrets kept in files show only their paths, as before.

- **`dagnats logs --level` and `logs search --level` match whatever case is given.** Log subjects carry the severity lowercase, so `--level=ERROR` built a subject that matched nothing. The level is now lowercased first.

## [0.0.67] - 2026-11-18

### Added

- **Bridge workers can release a held task for immediate redelivery (#1020).** A worker that must stop without a verdict, being restarted or past its stop budget, had no way to hand a claimed task back, so the task waited out the claim window (about 5 minutes) before another worker could take it; the workaround was a `pause` of 1ms. The new resolve action `{"action":"release"}` ends the claim and Naks it with no delay. Only the claim's holder may release it (`403` otherwise, `404` once released). It records no outcome and no failed attempt: the redelivery is the same attempt, the step is not failed, and the attempt's log subject ends with a `released` marker. Tasks have no delivery limit, so releases never exhaust one; for a journal step the claim after a release counts toward the restart limit, as after a disconnect. The Go `httpclient.Client.Release` and the TypeScript `TaskContext.release()` call it.

### Changed

- **A dagnats is documented as one trust domain (#909, #862).** Every program on a dagnats is trusted by whoever runs it. Parties that don't trust each other each run their own dagnats, rather than share one, so per-program NATS accounts aren't planned. The known cross-program gaps inside one account (JetStream reply reflection, push-consumer delivery subjects, inbox forgery) are accepted by design, not pending fixes. A join key admits a program into that trust domain, so give one only to a party you would let run code on the host, and don't leaf-link a dagnats to one whose operator you don't trust. The configuration and wire-protocol docs and the `program` package's threat model now say so.

- **`dagnatstest` prints each node's nats-server warnings and errors when a cluster test fails (#1015).** `StartTestCluster` keeps the last 200 Warn, Error and Fatal lines of every node's nats-server and dumps them in the failed test's output, so a failure caused by the cluster itself (a lost leader, a storage fault) shows its cause.

- **The embedded NATS server is 2.15.3 (#1016)**, a patch release, and golang.org/x/sync is 0.25.0 (#1017).

## [0.0.66] - 2026-11-12

### Fixed

- **A worker lane no longer sits idle for 30s when its first pull misses the consumer (#992).** On a replicated cluster, a lane's first pull can reach the worker's server before the consumer leader's interest does and be answered "no responders". Nothing is then outstanding, and nats.go pulls again only after two missed idle heartbeats, half the 30s expiry each, so the lane waited about 30s after every worker restart and logged two warnings. Task and sticky lanes now ask for a 1s idle heartbeat, so a missed pull is retried within about 2s (measured: 30.0s before, 2.0s after). Pulls stay at 2 a minute per idle lane; idle heartbeats rise from 4 to at most 60 a minute per lane. In a lane's first 10s, "no responders" and "no heartbeat received" now log at Debug; later, and for every other consume error, the lane still warns.

- **Cancelling a run queued behind a concurrency limit cancels it (#1008).** A `pending` run waiting for a slot ignored `workflow.cancelled` while `runs.cancel` replied `cancelled`, and the run started when a slot freed. The cancel now finalizes it as cancelled with a revision-checked save, gives back any admission it holds, and the run is never dequeued. The dequeue moves a run to running with a save checked against the revision it loaded, so on any number of engines exactly one of the cancel and the dequeue wins the run. A dequeue that finds its run already taken, cancelled or started by another engine's dequeue, goes on to the next queued run (up to 4 tries, then a WARN), so a freed slot is not left idle. One that loses to a cancel after taking the slot gives the slot back; one that loses to another dequeue leaves the winner's slot alone. If giving the slot back fails, the release is recorded as owed on the cancelled run and the reconciler frees the slot, as for any other failed release. `workflow.runs.active` is not decremented for a run that was never running.

## [0.0.65] - 2026-11-12

### Fixed

- **A run can be read and cancelled as soon as `runs.start` returns its id (#1006).** `runs.get` and `runs.cancel` (the program-scoped `api.p.<program>.runs.*` routes, and every reader of `Service.GetRun`, including `GET /runs/{id}`) looked only at the run's snapshot, which the orchestrator writes when it handles `workflow.started`. In the tens to hundreds of milliseconds before that, both answered `workflow run not found`, and a run cancelled in that window went on to execute. A run with no snapshot is now looked up by its `workflow.started` event in the history stream, read through the stream leader so a start just published is visible: `runs.get` answers it as `pending`, the ownership check uses the workflow the event names, and `runs.cancel` publishes `workflow.cancelled` as usual. A run whose snapshot was pruned stays not found. In the engine, a start that finds a cancel already behind it in history finalizes the run as cancelled without dispatching anything, and a cancel handled before its run's start (a redelivery, or another engine taking it first) creates the run's snapshot as cancelled from the start event, so the start then skips it. Every top-level start now creates its snapshot with a KV Create, so a start and a cancel racing on two engines cannot both create the run; a start that loses to the cancel gives back its admission claim. A `workflow.cancelled` for a run that never started is dropped instead of being retried into `DEAD_LETTERS`. A start that claimed its concurrency slot and stopped before its first save no longer leaks that slot when a cancel finalizes the run first: the cancel releases it, and so does any start redelivered for a run that is already terminal.

- **`Service.GetRun` succeeding no longer means the run's snapshot exists (#1006).** For a run whose start is not handled yet, `GetRun` (and `GET /runs/{id}`, `runs.get`) now returns a `pending` run built from its `workflow.started` event: no store revision, no run index entry, and it is not listed by `runs.list` until the engine writes the snapshot. Code that waited for `GetRun` to succeed as a sign the engine had created the run should wait for the status it needs instead. `dagnatstest.RunFixture.Snapshot` now reads the engine's snapshot from the store and waits up to 10s for it, rather than returning `GetRun`'s pending view.

- **A run id containing a NATS wildcard no longer reads another run (#1006).** The stream-leader KV read used `run.<id>` as a `last_by_subj` subject, so `GET /runs/*` or `runs.get` with `*` or `>` returned the newest snapshot of some other run. `natsutil.KVGetLeader` now refuses keys jetstream would refuse (`jetstream.ErrInvalidKey`), and such a run id is not found.

## [0.0.64] - 2026-11-11

### Fixed

- **Loggers derived with `slog.With` share the console's log ring, without a data race (#1002).** The log ring's `WithAttrs` and `WithGroup` copied the ring's records, subscribers and counters into a new handler without holding its lock, while `Handle` changed them under it. A derived logger also wrote into its own diverging copy, so records logged through `logger.With(...)` never reached the console's Logs page or its live tail. v0.0.63's nats-server log forwarding made it visible: `program.Run`'s `slog.With` raced nats-server's shutdown logging under `-race`. The ring's state now lives in one shared struct that every derived handler points to, so derived handlers copy only their own attrs and groups.

## [0.0.63] - 2026-11-11

### Added

- **`server.Config.IgnoreSignals` lets an embedding host own shutdown order (#998).** `Server.Run` handles SIGINT and SIGTERM itself, so a binary that embeds the server and runs programs in the same process (notify compiled into an app, for example) had the engine draining while its programs were still stopping. With `IgnoreSignals` set, `Run` ends only on `Stop()` or an HTTP error, so the host stops its programs first and then the server. Default off: `dagnats serve` and existing embedders still shut down on a signal. `Run` also releases its signal channel on return.

### Fixed

- **A server whose JetStream was turned off by a full disk now exits once the disk recovers, so its supervisor restarts it (#999).** On a storage failure nats-server logs `JetStream out of resources, will be DISABLED`, shuts JetStream down on that server and never turns it back on; the node stayed in the cluster without JetStream until someone restarted it, and two such nodes cost a region its meta quorum for 10 hours. The disk monitor now checks, on every tick, whether JetStream is configured but off. While the disk is still below the low-space threshold it logs at ERROR and waits, so a full disk does not crash-loop; once the disk is OK it logs `exiting so the supervisor restarts it`, shuts the server down, and `Server.Run` returns `server.ErrJetStreamDisabled`, which `dagnats serve` turns into exit status 1. Embedders get the error from `Run` and decide. Each check that finds JetStream off counts on the `server.jetstream_disabled_checks` metric. JetStream is never re-enabled in process: on a cluster a restart is the supported way back into the meta group.

- **nats-server's own log lines now reach dagnats's log.** The embedded server ran with logging off, so the line naming the cause of #999 never appeared. Its Warn, Error and Fatal lines now go to `slog` with `component=nats-server` (Fatal at ERROR with `fatal=true`, without exiting); Notice lines go out at INFO once the server is ready (route, leaf and leader changes) and at DEBUG before then, which keeps nats-server's startup banner out of the default log. Debug and Trace are dropped.

## [0.0.62] - 2026-11-09

### Fixed

- **An input queued while another engine commits an agent loop's wait for input now wakes the loop.** With two or more engines on one cluster, an engine handling `step.input.queued` for a step that already had inputs returned without saving. A second engine that had checked for queued inputs just before the submission landed then saved the step as waiting, with nothing to conflict with. That wait was never woken, so the loop stalled. The input event now always saves the step, so the competing wait save conflicts and runs its inputs check again.

- **`dagnats-mcp-duckdb` reads `s3://` data and lake dirs over TLS (#841).** Locking file access to the data and lake dirs also stopped DuckDB's `httpfs` from reading the CA bundle it verifies TLS with, so against R2 (or any `https://` endpoint) every read after the lock failed with `Cannot read a CA certificate bundle`, and `--lake-dir s3://...` failed at startup. The server now points `httpfs` at one bundle (`SSL_CERT_FILE`, or the first of httpfs's own paths that exists) and allows that file alone through the lock. Checked against the live lake at `s3://lode/mesh`: views `dagnats_stream_agent_journal` (1662 rows, seqs 1-1662) and `notify_stream_notify_analytics`.

### Added

- **A program can be minted an HTTP-bridge worker token scoped to its task types.** A manifest with `BridgeToken: true` (`bridge_token` in JSON) gets, on every attach, a new worker token whose `task_type_prefixes` are the manifest's `TaskTypes` exactly as declared (labeled `program:<name>`, created by `programs`), so a bridge worker, a TypeScript one for example, shares the program's identity across NATS and HTTP. `program.Run` hands the bearer to the program as `Host.BridgeToken`, and always confirms on its own connection for such a manifest, because the bearer is only ever in the reply to a confirmation, never to `api.programs.register`, whose anonymous caller proves only a join key. Each attach revokes the program's previous token (the record keeps its ID, never the bearer), so there is one live token per program and a second instance of the same program revokes the first's; a restart rotates it. A server with no worker token store, or one that needs no client login (open mode, where a confirmation proves nothing), refuses such a manifest with `bridge_token_unavailable`, and `Validate` limits it to 32 task types of 64 bytes each, what the token store accepts.

## [0.0.61] - 2026-11-08

### Fixed

- **A program's first registration no longer fails with "confirmation still pending" on a cluster.** The registrar read program records with a KV direct get, which any replica of the R3 `programs` bucket may answer. Right after a confirm promoted a pending record, the reply's re-read could come from a replica that had not applied the promotion, so the reply asked for another confirmation and `program.Run` failed (lode's first start on the eu mesh; systemd's restart then succeeded). Every registrar record read now goes through the stream leader (`natsutil.KVGetLeader`), which has applied every acknowledged write; that also covers the compare-and-set reads behind promotions, updates and expiry.

- **The flat config parser no longer warns about `dagnats.yaml` sections.** `dagnats serve --config` reads the same file twice: the flat server keys (`http_addr`, `nats_port`, ...) and the configfile sections (`workflows`, `triggers`, `policy`). The flat parser logged every section line as an unknown key, so a node with `policy.archives` logged `unknown config key: policy`, `archives` and `lode` at each start. It now skips a section's top-level line and every indented or list line under it, and still warns about an unknown flat key. The section names come from `configfile.Sections()`, read from the file schema's yaml tags.

### Changed

- **Archived journal times are exact for rows lode archives from main-d047c52 on.** lode now stores each message's nanosecond timestamp and returns it from `lode.stream.<domain>.<stream>.range`. Rows archived before then keep microsecond precision, so `dagnatsext.ArchivedMessage.Time` is still documented as not comparable for equality with a live record's. The operations and journal SDK pages say the same.

## [0.0.60] - 2026-11-08

### Fixed

- **Ordered-consumer reads no longer fail with "no responders" on a cluster.** nats.go replaces an ordered consumer's server-side consumer on every `Fetch`, `FetchBytes`, `FetchNoWait` and `Next`, and on a cluster places each replacement on any stream peer. A pull sent before the reader's server has learned the new consumer's interest found nobody, so `GET /runs/{run}/steps/{step}/journal` answered 500 `nats: no responders available for request` partway through a read: on the eu mesh, 13 of 15 full reads of a 193-record journal. The `natsutil.OrderedConsumer` wrapper, which every ordered-consumer reader goes through (journal and log pages and follows, `dagnats logs`, `trace`, `metrics`, `clean`, span reads), now repeats such a fetch up to 6 times, about 400ms in all, and nats.go resumes it one past the last delivered message. A server that keeps answering "no responders" still surfaces after the bound.

## [0.0.59] - 2026-11-08

### Changed

- **`sdk/httpclient` is documented as a minimal example, not a reference client.** The #851 TypeScript client (`sdk/ts`) carries the whole bridge protocol; the Go client still lacks `failure_type`, heartbeat, journal actions and `inputs.place`, and maps every 409 to `ErrRunCancelled`. Its package comment says so and points Go workers at `worker` and other languages at `sdk/ts`.

### Added

- **`AGENT_JOURNAL` carries a protected floor for archivers.** The engine on the JetStream meta leader publishes stream metadata `dagnats.protected_floor` (a decimal sequence) and `dagnats.protected_floor_at` (RFC3339): the lowest sequence a live run's agent step still reads on its next delivery. For each non-terminal run's step that is the commit of the iteration before its current one, or the current iteration's first record if lower; a step with no earlier commit, and a fork with its parent chain, is protected from its first record; with no live journal it is `LastSeq+1`. Earlier, finished iterations fall below it, so a long chat does not pin the journal. It is written when it changes, at most once a minute, and refreshed at least every 5 minutes. Archivers must never purge at or above it, and must purge nothing when it is missing, malformed, future-dated or older than 10 minutes. A pass is bounded (10,000 live runs, 1,024 journals per run, 500,000 records read headers-only) and skipped with a warning past it. Stream provisioning now keeps metadata it did not set, so a restart no longer wipes these keys.

- **Journal reads fall through to the archive for records purged from `AGENT_JOURNAL`.** When the first record a read holds names a predecessor (`Nats-Expected-Last-Subject-Sequence`) below the stream's `FirstSeq`, dagnats reads the step's purged part from the archive over `lode.stream.<domain>.AGENT_JOURNAL.range` (`default` for a server with no JetStream domain), continues from JetStream, and checks the record chain across the boundary. It covers `journal.Open` and `journal.Read` (Go workers, `dagnats journal check`, forks, inputs checks), the bridge's `journal.view`, `journal.read` and `load_checkpoint`, the engine relay's `journal.view` for program workers, and `GET /runs/{run}/steps/{step}/journal` pages and follows. It fails closed, naming the run and step, with `journal.ErrArchive` (no archive, `not_archived`, `unknown_epoch`, any gap, busy past 5 retries, a 15s request or 2-minute read timeout) or `journal.ErrDiscontinuous` (a hole or duplicate). `Open` needs nothing before an earlier iteration's commit, so a step purged down to the protected floor opens without asking the archive; one purged past it fails instead of starting from nil state. A step purged whole is read from the archive when it can have had history (a later iteration, a retry, a fork's parent; never a new step's first open), and a later iteration or fork parent the archive holds nothing of fails with `journal.ErrArchive`; the next record written carries `Dagnats-Journal-Prev-Seq` so the chain continues. Empty pages with an advancing `next_seq` keep paging; a stalled page, `not_indexed` and any unknown code fail. Before this, a purged journal replayed silently with its early records missing. A journal JetStream holds in full never asks the archive. The seam is `dagnatsext.ArchiveReader` with `dagnatsext/archivenats.NewReader`, which pages, joins split messages and retries `busy`. Only dagnats asks: `program.PermissionsGranted` now takes the server's domain, denies every program publish under `lode.stream.>`, gives a program with an effective archive grant on `<S>` subscribe on `lode.stream.<domain>.<S>.range`, and denies the others subscribe there. A `jetstream_domain` of `default` logs a startup warning.

- **`Running.Status()` reports the program's connection, for a host's health endpoint (#898).** It returns a `program.ConnStatus` value: `Program`, `State` (`ConnConnected`, `ConnReconnecting` or `ConnClosed`), `ServerURL`, `ServerName`, `ServerVersion`, `ClusterName` (empty unless connected), `Reconnects` and `LastError`, plus `Connected()`. It describes the program's own connection, not the anonymous registration one Run dials first, is safe to call concurrently, and reports `ConnClosed` after `Stop`. It is a value rather than the `*nats.Conn` so a host cannot publish under the program's identity or bypass Run's inbox and auth guarantees. Worker consume health (#885) is not in it yet.

- **Agent runs can be forked at a point in a step's journal.** `POST /runs/{run}/fork` (and `api.runs.fork` over NATS) with `{"step","seq"}` starts a new run of the parent's workflow, at the parent's pinned def version and with its input and labels. The forked step's journal starts with a `fork` record (`{"parent_run_id","parent_step_id","parent_subject","parent_seq"}`), and opening it replays the parent's records of the forked iteration up to `seq`: recorded model responses and tool results are reused, an unsafe call left unfinished there is answered as interrupted, and calls after the point run afresh. The parent steps that finished and do not depend on the forked step are reused from the parent, not executed again; the forked step's dependents run afresh. Go workers and bridge workers (`journal.view`, `load_checkpoint`) replay a fork the same way, forks of forks follow the chain, and `dagnats journal check` understands forked journals. The run snapshot records `forked_from`. Admin only. A fork needs the parent's journal records still in `AGENT_JOURNAL`, and a forked step run by a program's worker cannot read its parent through the relay yet.

## [0.0.58] - 2026-11-08

### Fixed

- **A cron trigger no longer starts two runs for one minute on a cluster.** `notify.health-verify-daily` (`17 6 * * *`) started runs at 06:17:02Z and 06:17:21Z from two nodes. Every node runs a cron scheduler, and the only cross-node guard was the `workflow.started` message id, which WORKFLOW_HISTORY remembers for 5 seconds, so ticks 19 seconds apart both fired. Before firing, the scheduler now claims the minute with an atomic create/update on a per-trigger `<id>.cron_claim` key in `trigger_state`; only the winner fires, and backfill uses the same claim. If the claim hits a KV error the tick is skipped and retried on the next tick, and the claim winner retries its own fire up to 3 times (same message id, inside the 5 s duplicate window). The claim is never released: if every retry fails the node logs an ERROR and keeps it, because a failed publish is ambiguous and a visible lost fire beats a silent double fire.

- **A deferred dispatch no longer spends a retry.** When a rate limit, a task concurrency limit or a soft-sticky fallback deferred a task before any handler ran, the re-dispatch was stamped one attempt higher than the dispatch it replaced. The handler saw "attempt 2" on its first run, and the retry budget counted the deferral as a spent attempt, so a rate-limited step with `max_attempts: 3` ran 3 times instead of 4. The re-dispatch now carries the deferred dispatch's own attempt and dispatch nonce; retries after a handler failure still start a new attempt with a new nonce. A deferral timer left in SLEEP_TIMERS by an older binary re-sends the attempt the run snapshot already counts for the queued dispatch.

- **A rate-limited or concurrency-limited map instance now runs.** When a limit deferred one instance of a map step, its retry timer looked the instance up as a step of its own. The run snapshot has no such step (it tracks instances on the map step), so the timer was judged stale and dropped: the instance never ran and the run never finished. The timer now checks the instance on its map step and re-sends it under the attempt and nonce it was dispatched with. A timer that is really stale (the map step finished or failed) is still dropped, with a WARN log naming the run, step and reason. Each instance's task concurrency slot is now released when the instance completes or fails, when its map step fails fast, and when its run is cancelled. Before this, instances never released their slots, so a concurrency-limited map ran only its first instances.

- **A deferred dispatch can no longer go past its limit when it is re-sent.** When the rate limit or the task concurrency limit deferred a task, the retry timer re-sent it without checking the limit again. Every dispatch deferred at the same time shared one delay, so they all went out together: with `max_task_concurrency: 1`, two tasks could run at once, and a 1-per-second rate limit let a burst through. When the timer fires, the dispatch now goes through the same checks as a fresh dispatch, with the same attempt and nonce. A rate deferral asks the limiter again, then takes a concurrency slot. A concurrency deferral only takes the slot, since it has already used its rate tokens. If the dispatch is still over a limit, the timer fires again later. A slot already held is not taken twice. If the send fails, the timer retries it with the same slot. A soft-sticky fallback, which also uses the rate timer, is not charged rate tokens again. A rate timer scheduled by an older binary can't be told apart from a fallback, so it skips the rate check once.

### Added

- **The lake can store bytes, for lode's archive of sealed streams.** `lake.TypeBytes` is a nullable Parquet BYTE_ARRAY with no logical type, which DuckDB reads as BLOB; a column takes `[]byte` (nil is NULL). `lake.Schema.PayloadBytes` makes the reserved `payload` column bytes too, and rows of such a table carry `writer.Row.PayloadBytes` instead of `Payload` (`Append` refuses the wrong kind). The setting is per table, so one part never mixes kinds. A bytes table's batch digest hashes `PayloadBytes` and a `payload:bytes` marker; the digest, part names and Parquet of every existing string-payload table are unchanged.
- **`s3store.Store.ListFrom(ctx, prefix, startAfter, limit)` lists the next keys after a given one.** It uses S3 ListObjectsV2 `start-after` and returns at most `limit` names plus `more`, true when keys remain, so a reader finds "the first keys after X" in an ever-growing prefix with one bounded listing and never truncates silently. `List` is unchanged.

- **Programs can be granted archive rights on JetStream streams.** A program declares the streams it archives in `Manifest.Archives`, and the operator grants them in dagnats.yaml under `policy.archives: {<program>: [STREAM, ...]}`. Only streams both declared and granted get rights (deny-by-default); a mismatch is logged. On each, the program may read stream info, list consumers and read any consumer's info (for ack floors), create, pull from and delete one named consumer, `<program>_archive` (`program.ArchiveConsumer`), and purge the stream. No acks and no publish on the stream. Editing `policy.archives` reloads the program users live. `program.PermissionsGranted` and `program.EffectiveArchives` compute the result; `programs.UserPermissions` takes the grant. Purge is a whole-stream right, so grant it only to trusted programs. This is the grant lode needs to drain streams to object storage.

## [0.0.57] - 2026-11-07

### Added

- **`lake/s3store` is the lake writer's S3 store.** It is the pure-Go S3-compatible store moved from lode (`snapshot/s3store`, lode commit 41401ab): a SigV4 client over net/http with no SDK, for R2, Garage, Tigris, MinIO and S3. It satisfies `writer.Store` and keeps `Has`, `List` and `Delete`. `Put` is a conditional create-only PUT, with a HEAD-first fallback (`NoConditionalPut`) for Garage v2.1. Errors are `s3store.ErrExists` and `s3store.ErrNotFound`, matching `fs.ErrExist` and `fs.ErrNotExist`. `List` follows continuation pages and errors past its limit. `Config.ObjectSizeMax` (default 128 MiB) replaces lode's snapshot constant. Lode can drop its copy and import this one.

- **A warning before the agent journal fills.** Every 60 seconds the server reads AGENT_JOURNAL's size. At 80% of its byte ceiling it logs an `ERROR` (repeated at most every 10 minutes) saying new records will be refused at 100%, reports `agent_journal` (`bytes`, `max_bytes`, `warn_bytes`, `filling`) in `/health/cluster`, and adds `agent_journal` to `jetstream.degraded`; the status stays 200. It logs `INFO` once the journal drops back below.

### Changed

- **History is kept by size, not by age.** How long to keep history is the consumer's call, so dagnats no longer deletes it on a timer. WORKFLOW_HISTORY (was 30 days), EVENTS (14 days), DEAD_LETTERS (30 days), TELEMETRY (7 days) and TRIGGER_HISTORY (30 days) have no age limit: each is a ring buffer that keeps as much as its share of `max_store_bytes` holds and drops the oldest message only when full. Their byte ceilings are unchanged. Limits whose expiry is behaviour stay as they were: dedup windows, idempotency keys, worker liveness, sticky routing, approval tokens, debounce state, checkpoints, the console audit log and `DAGNATS_BUILD_LOGS_TTL`.

- **AGENT_JOURNAL never drops a record.** It had a 30-day age limit and dropped its oldest records when full. It now has no age limit and refuses new appends when it reaches its ceiling (discard new), so an agent step fails loudly instead of losing the records it recovers from. See the journal warning under Added.

- **`runs_max_age` is unset by default, and `workflow_runs` is pruned by size.** The default was `720h`. Now the engine's run pruner always holds the `workflow_runs` bucket to 8% of `max_store_bytes`: when the bucket is over, it deletes the oldest terminal runs by completion time until it is under 90% of that share, at most 10,000 per 10-minute pass. In-flight runs are never touched, and the run indexes are removed with each run. The bucket gets no byte ceiling, because a full KV bucket refuses writes. `runs_max_age` (and `DAGNATS_RUNS_MAX_AGE`) still work: a duration adds age pruning on top of size pruning; unset, `0`, `off` and `disabled` mean no age pruning. `server.DefaultRunsMaxAge` is removed. A split `dagnats-engine` reads the store budget from the server it connects to.

  **Upgrade note.** On upgrade, existing streams are updated in place: the history streams stop aging out, and the journal switches to refusing appends when full. No stream data is deleted at upgrade, but if `workflow_runs` already holds more than 8% of `max_store_bytes`, the first passes after upgrade delete its oldest terminal runs, 10,000 per pass, until it fits. Storage now fills to each store's ceiling over time rather than staying at what the age limits kept, so give the disk headroom for the whole of `max_store_bytes`. Set `runs_max_age: 720h` to keep the old run retention.

## [0.0.56] - 2026-11-07

### Fixed

- **A program's sticky consumer is recovered after the server reaps it.** The worker's sticky-lane recovery (0.0.52) first looks its consumer up by name, but a program's NATS user was granted only `NEXT`, `ACK` and `CREATE` on `STICKY_TASKS`, not `CONSUMER.INFO`. The server dropped each lookup, so every attempt timed out at 5 s and never reached the recreate. After 40 attempts, about 20 minutes, the lane waited for a consume error that could not arrive, because Consume had already ended. That sticky queue stayed dead until the program restarted, as notify saw for its in-app and email workers after a boot and after a control-plane blip. Now:
  - programs are granted `$JS.API.CONSUMER.INFO.STICKY_TASKS.*`, under the same documented residual as `NEXT` and `CREATE`: it needs the consumer's unguessable name and discloses nothing new;
  - a pass that runs out of attempts starts another itself, still at most one pass per retry interval;
  - the first failure of a pass is logged at `WARN` with its error, and a pass that runs out is logged at `ERROR` with the last error.

- **A resent dispatch keeps its attempt number, so a step that ran once reports attempt 1 (#953).** When the engine resent a step saved as dispatched but never sent, it numbered the resend as a new attempt. The step's `step.queued` had usually already counted attempt 1, so the resend went out as attempt 2 under the original's msg id, and JetStream kept whichever copy arrived first. A step that ran once could then show `attempts: 2` in its snapshot, hand its handler attempt 2, and lose one retry from its budget. A dispatch and its resends now carry the same attempt and dispatch nonce, so a worker's completion is accepted whichever copy it ran, and a genuine retry still gets the next attempt and a fresh nonce. The step's own `step.queued` no longer triggers the resend either: it is published while the original send is still in flight. A real crash between save and send is still healed by the redelivered event or the reconciler.

- **`runs.start` idempotency is now atomic (#946).** A workflow with an `IdempotencyKey` checked the key, published `WorkflowStarted`, and only then wrote the key, so a retry that arrived while the first start was in flight started a second run, and any KV error on the check silently skipped dedupe. The start now claims its run ID with KV `Create` before publishing, the way keyed child spawns do. A call that finds an existing claim returns the stored run ID, republishing `WorkflowStarted` for it only when that run does not exist yet (the stream drops the duplicate if the original landed). A KV error on the claim or the read now fails the start instead of running without dedupe, and so does a missing `idempotency_keys` bucket. If the publish fails after the claim, the error is returned and the claim is kept, so the retry heals it.

## [0.0.55] - 2026-11-07

### Added

- **A program can register cron triggers for its own workflows (#957).** `api.p.<name>.triggers.create` takes a `TriggerDef` and `api.p.<name>.triggers.delete` takes the trigger ID as plain text; replies are `{"status":"created","id"}` and `{"status":"deleted","id"}`.
  - Both the trigger ID and its workflow must be under `<name>.`, and only `cron` may be set (no subject, webhook, HTTP, external, run-terminal or debounce).
  - The handler stamps `source` as `program:<name>`. Create is an upsert by ID, so a program re-asserts its triggers on every start, but it refuses to overwrite a trigger whose source is not its own, such as an operator's trigger under the prefix.
  - Delete answers `trigger not found` for a missing trigger, one outside the prefix, or one the program did not create.
  - No permission changes: programs already publish under `api.p.<name>.>`, and the `triggers` bucket stays read-only to them. There is no list route.

### Fixed

- **A queued run is no longer missed when the store holds more than 1000 runs.** When a run of a concurrency-limited workflow finished, the engine looked for that workflow's oldest pending run by listing every `run.*` key in the bucket, across all workflows, and reading only the first 1000. A mesh holding more runs than that within its retention window (one forge had about 4,000 in 30 days) could miss a pending run outright. If every remaining run was pending, nothing would start it. It also logged "pending scan degraded" on every completion, and listed the whole bucket plus up to 1000 reads each time. The scan now reads the existing `runactive` index, which holds only in-flight runs, so terminal history never hides a pending run, never counts toward the cap, and costs no reads. The cap and its warning remain for more than 1000 in-flight runs.

## [0.0.54] - 2026-11-06

### Added

- **A connection traffic monitor flags client connections stuck in a loop (#955).** Every minute each node samples its embedded server's client connections, in-process ones included. A connection whose inbound rate stays at or above `conn_msgs_warn_per_sec` (`DAGNATS_CONN_MSGS_WARN_PER_SEC`, default 100 msgs/s) for 5 consecutive samples is hot:
  - it is logged at `ERROR` with its cid, name, address, account and rate, again at most every 10 minutes while it stays hot, and at `INFO` on recovery;
  - `/health/cluster` lists it under `traffic` and adds `traffic` to the degraded list, still answering 200, as low disk does.

  A client that retried a failing request with no backoff previously held cores and route bandwidth for hours with a quiet log and a green health report (#952).

### Fixed

- **The console metrics pump no longer spins when its TELEMETRY consumer vanishes (#954).** `Fetch` reports most faults, such as the 503 for a consumer that no longer exists, on the batch rather than in its own return value. The pump read only the latter, so once its ephemeral consumer was gone, here because the server holding it was retired from the cluster, it re-fetched about 300 times a second with nothing logged. Now every fetch fault is logged and backed off for 1 s. A gone consumer is recreated, resuming just after the last ingested record.

## [0.0.53] - 2026-11-06

### Fixed

- **A program can read a KV bucket in another JetStream domain (#949).** A program's NATS user got only `$JS.API.*` subjects for its `Reads`, so a program in one region opening a bucket in the other with `jetstream.NewWithDomain`, which sends `$JS.<domain>.API.*`, was denied and saw `context deadline exceeded`. A `Reads` entry may now name the bucket's domain, `<domain>:<bucket>` such as `eu:chat_cards`, and the program gets the same read-only grants (stream info, direct get, and consumer create, info and delete for a watch) under `$JS.<domain>.API.` instead; the flow-control grant and deliveries on its own inbox are unchanged. A bare entry still means the server's own domain. The domain must be one NATS token of at most 64 bytes, checked by the same rule as `jetstream_domain`. The bucket follows the bare rules (another program's `<program>_<rest>`, never an engine bucket), except that a domain-qualified read may name the program's own prefix, whose full access is local. Adding one is a widening like any new read: the join key must cover the bucket's owner, whatever the domain.

## [0.0.52] - 2026-11-05

### Added

- **`retire_peers` (`DAGNATS_RETIRE_PEERS`) removes servers leaving the cluster from the JetStream meta group.** A node switched off for good, such as one moving to another region, stayed a meta-group member: it counted towards quorum and every replica it held was lost redundancy, and removing it needed `$JS.API.SERVER.REMOVE` from the system account on the meta leader. Now the meta leader removes each listed server, by peer ID, once it has seen it offline and not current at every check for 2 minutes (a meta leader that restarted after the server stopped still finds it by peer ID), one per check, and JetStream re-places its stream and consumer replicas onto the remaining servers. An online server is never removed. It shares the in-process system user and the per-minute check with `preferred_leaders`. The list holds at most 8 names and may not name this node's `nats_server_name` or a `preferred_leaders` entry; either fails config load.

### Fixed

- **A worker recreates its sticky consumer when the server deletes it.** The sticky consumer on `STICKY_TASKS` is reaped after 5 minutes without a pull (`InactiveThreshold`), as happened when a JetStream leadership change kept a worker's pull down that long. nats.go never recreates a consumer, so from then on the worker logged `consumer error ... nats: no responders available for request` every 30 s and no step bound to that worker id reached it until it restarted. Now a "no responders", "consumer deleted" or "consumer not found" consume error starts a recovery: if the server no longer has the consumer, the worker recreates it under the same name and config, logs one `WARN` (`sticky consumer was deleted by the server; recreated it`), and consumes it again. The recreated consumer starts just after the newest task the worker was delivered, so tasks it already handled are not replayed. Attempts back off from 1 s to 30 s, at most one recovery pass runs per second, a pass gives up after 40 attempts until the next consume error, and `Stop` ends a recovery at once. A leadership change that leaves the consumer in place changes nothing. Shared `TASK_QUEUES` consumers have no `InactiveThreshold`, so the server never reaps them; one deleted by hand is still not recreated.

## [0.0.51] - 2026-11-05

### Added

- **`engine: false` (`DAGNATS_ENGINE=false`) makes a node replica-only.** It stays a JetStream voter and replica. It still runs health (`/health/cluster` reports `replica_only`), its program users, the leader rebalancer and the disk monitor. It runs no orchestrator, control plane, program registration, bridge, triggers, embedded workers or `dagnats.yaml` watcher. Control-plane requests through it are answered by the engine nodes, and its other HTTP routes answer 503 `replica-only node: engine off`. This is for a node across a slow link: on the mesh, mesh-mini's engine pulled a third of the shared work and paid the transatlantic link on every KV round trip.
- **A cluster node can hold `leaf_remotes` to link two regions (ADR-031).** `nats_cluster_routes` and `leaf_remotes` were mutually exclusive. They may now both be set when the node has a `jetstream_domain` (or `region`), which must differ from the remote cluster's. Without a domain, config load fails as before. Every node of one region lists every leaf listener of the other, and each region keeps its own meta group, streams and engine when the link or the other region is down.
- **`region` (`DAGNATS_REGION`) names a regional cluster (ADR-031).** One key sets both `nats_cluster_name` and `jetstream_domain`, so a region's cluster name and JetStream domain cannot drift apart. Either key set explicitly to a different value fails config load with an error naming both. `/health/cluster` reports the answering node's `region`, and the console header shows it.
- **`leaf_listen_allow` (`DAGNATS_LEAF_LISTEN_ALLOW`) limits what a leaf link carries (ADR-031).** Two linked regions have the same stream subjects, so an unfiltered link stored a `task.>` publish in both regions and both engines ran it. The list, set on the listening server, is the only subjects the leaf login may publish and subscribe to; both servers enforce it. A region link sets `$JS.<eu>.API.>, $JS.<us>.API.>, $JS.ACK.>, $JS.FC.>, _INBOX.>`. Unset, the link carries every subject, as before. The list restricts subjects, not trust: a client in one region can still read the other's pull deliveries on `_INBOX.>` and manage its streams by domain, so link only regions that trust each other.

### Changed

- **Only `leaf_listen_user` can open a leaf link.** The leaf login moved into the server's users table, where nats-server enforces permissions, and every other login (the anonymous user, `nats_user`, program keys) may now connect only as a client, not as a leaf. A server that dials the leaf listener with no login or with a client login is refused, as before. `leaf_listen_user` must now differ from `nats_user` and may not start with `_dagnats_`.
- **`leaf_remotes` is now one leaf link that fails over between its URLs.** Each URL used to open its own link. When the URLs were nodes of one hub cluster, every message that crossed was delivered once per link: a region link stored each `task.>` publish three times and a fetch by domain returned nothing. A leaf that listed several hubs now links to one at a time and fails over to the next, instead of linking to each. All the URLs must use one scheme, since the link has one TLS setting; a mix of `tls://` and plain URLs now fails config load instead of failing to connect.

## [0.0.50] - 2026-11-04

### Added

- **A low-disk warning for the filesystem holding `data_dir`.** When a node's disk filled, its embedded JetStream went unhealthy and stayed that way until a restart, and nothing said why: `/health/cluster` returned 503 with "jetstream meta group not available" and the log showed only "context deadline exceeded". dagnats now checks free space at startup and every 60 s, and logs an `ERROR` naming the path, free bytes and threshold when it falls below `max(disk_free_min_bytes, 2 x max_store_bytes)`, repeating at most every 10 minutes and logging `INFO` on recovery. `disk_free_min_bytes` (`DAGNATS_DISK_FREE_MIN_BYTES`) sets the floor; `0` or unset means 10 GiB. `/health/cluster` reports `disk` (`free_bytes`, `threshold_bytes`, `low`) for the answering node, and a low disk adds `disk` to `jetstream.degraded` without changing the 200 status.
- **`Manifest.Discovers` lets a program discover named micro services (#931).** A program could not send `$SRV.INFO.<service>`, so notify could not find the Synadia v0.3 agents that register as the micro service `agents`. For each name in `Discovers`, `program.PermissionsFor` grants publish on `$SRV.PING`, `$SRV.INFO` and `$SRV.STATS` for that service and each of its instances (`$SRV.<verb>.<name>` and `$SRV.<verb>.<name>.*`), never the unnamed `$SRV.<verb>`. Replies come back on the program's own inbox. Names follow micro's rule (`[A-Za-z0-9_-]`, at most 64 bytes), at most 16, no duplicates. This is discovery only: calling a service still needs a protocol or one of the program's own subjects. Adding a name on an update widens the program, like a new protocol or read, so it needs a join key covering the program.

### Changed

- **`preferred_leaders` now moves the JetStream meta leader too.** Stream and consumer create, update and info go through the meta leader, so with it on the far node every one crossed the slow link. Clients cannot step it down: `$JS.API.META.LEADER.STEPDOWN` belongs to the system account, which the mesh exposes to no client. Each dagnats NATS server now has a built-in system-account user (`_dagnats_system`) with a random password per start, which only dagnats dials, in process. When the meta leader is not a preferred server and a preferred peer is current and online, it steps down in favour of that peer, at most once per check with a 5-minute cooldown. The new meta leader then moves the streams.

## [0.0.49] - 2026-11-04

### Added

- **`preferred_leaders` (`DAGNATS_PREFERRED_LEADERS`) keeps replicated streams' leaders on the servers you name.** JetStream elects any in-sync replica, so on a cluster with one node across a slow link, stream leaders drift onto it after restarts and elections, and every write to those streams then crosses the link. On a 3-node mesh with a laptop 160-700 ms from two cloud nodes, that took an agent's turns from 2.5 s to 8-10 s. With the list set, the node that is the JetStream meta leader checks 15 s after start and then every minute. It asks a drifted stream's leader to step down in favour of an in-sync preferred replica (`$JS.API.STREAM.LEADER.STEPDOWN` with a preferred placement), at most 4 streams per check, rotating over the preferred servers, and leaves each moved stream alone for 5 minutes. R1 streams are never touched. Empty, the default, is off.

## [0.0.48] - 2026-11-04

### Changed

- **The embedded NATS server is 2.15.2 and the client nats.go 1.55.0.** nats-server 2.15.2 carries security fixes: OCSP responses are bound to the certificate serial, leafnode ACLs no longer implicitly allow `$MQTT.>`, and recovered stream snapshots bound their subject lengths and counts. nats.go 1.55 stops a micro service on async errors only for its own subscriptions, and no longer closes a connection for good after a partial write. Also golang.org/x/net 0.62.0, and mcp-go 1.4.0 in `dagnats-mcp-duckdb`.
- **A worker with many task types starts much faster over a slow link.** `Worker.Start` set up each task type's consumers one at a time, and each type cost about seven sequential JetStream round trips: two lookups and two full consumer listings of `TASK_QUEUES` for orphan cleanup and the collision check, its consumer create, then a `STICKY_TASKS` lookup and the sticky consumer create. A program with 16 task types reaching a stream leader 160 ms or more away spent about 30 seconds there. Start now lists `TASK_QUEUES` once for every type's cleanup and collision check (still in task-type order, before any create) and looks up `STICKY_TASKS` once, then creates the types' consumers up to 8 at a time. As before, no type is started after one fails, the first failing type in task-type order leads the error, and an assertion in a type's setup panics on `Start`'s goroutine. The consumers created are unchanged.

## [0.0.47] - 2026-11-01

### Fixed

- **A program's connection survives a dagnats node restarting.** A node serves clients before it has loaded its program users from the `programs` bucket (that needs JetStream, which starts with the node), so for a while it refuses every program key: about 22 seconds on a 3-node mesh. nats.go gives up after the same authorization error twice, so the program's connection closed for good, the process exited, and `program.Run`'s first dial gave up after 10 seconds. The connection now keeps retrying through refusals of its key, at first dial and on reconnect, for up to `program.Options.AuthRetryWindow` (default `program.AuthRetryWindowDefault`, two minutes), logging one warning per streak. It closes only if the refusals outlast the window, so a program whose key was really removed still ends.

## [0.0.46] - 2026-11-01

### Upgrade notes

- **NATS control-plane requests are now answered by one node.** On a cluster every node used to handle each `api.*` request (the endpoints had no queue group). Now one node handles each, through the queue group `dagnats-api`. A client that relied on that, for example `nats req --replies 0` to reach every node, now gets one reply. `api.cluster.health` is still answered by every node.

### Changed

- **Re-registering an unchanged workflow writes nothing.** A program re-registers every workflow on each boot, and each `workflow_defs` write is a replicated round trip (about 160 to 430 ms on a high-latency R3 mesh). When the definition's version is already retained and the latest pointer already holds the same bytes, a register is now two reads (the pointer read from the stream leader, as since #895) and no writes. A changed definition still writes its version and moves the pointer, and concurrent registers are still last-writer-wins.

### Fixed

- **One `api.runs.start` over NATS started a run on every node of a cluster.** Every node handled each unscoped control-plane request, so one start minted a run per node, an idempotency key's check-then-create raced across nodes, `api.runs.spawn` without a key spawned one child per node, and `api.workflows.register` and `api.runtimes.register` spent a rate-limit token and wrote an audit row on every node. Every `api.*` endpoint is now in one queue group, as `api.p.*` and `api.leases.*` already were.

## [0.0.45] - 2026-11-01

### Fixed

- **Raising `max_store_bytes` can be rolled out node by node.** A node restarted with a larger budget than its peers asked for stream ceilings the peers could not reserve yet. JetStream refused the update with 10047 ("insufficient storage resources available"), and dagnats exited with `setup NATS resources: create stream WORKFLOW_HISTORY: ...`, so systemd crash-looped it. Now an existing stream or bucket whose larger ceiling is refused keeps its current config, with a warning naming the stream and its current and wanted `MaxBytes`, and it grows on a later start once every peer's budget allows. Creating a stream that does not exist yet still fails.

## [0.0.44] - 2026-11-01

### Fixed

- **A program can follow its own live output (#912).** `program.PermissionsFor` granted publish on `stream.p.<name>.>` and `logs.p.<name>.>` but not subscribe, so under enforcement a program could not watch its own build's live output (`stream.p.<name>.<run>.build`) and the view stayed silently empty. It now may subscribe there too; another program's output stays denied.

## [0.0.43] - 2026-11-01

### Upgrade notes

- **Run only trusted programs.** These permissions are guardrails against mistakes, not an isolation boundary. A program can still write arbitrary data into the account through JetStream reply reflection (nats-server does not check a JetStream reply subject against the requester's permissions), so run only trusted programs until per-program NATS accounts land ([#909](https://github.com/danmestas/dagnats/issues/909)). Every node now derives a program's NATS permissions from its stored manifest and ignores any stored permission set, so a forged `programs` record cannot grant itself more than its manifest does; the record no longer carries a `permissions` field.
- **In open mode (no `nats_user`), a client that presents credentials the server does not know is now rejected.** Before, an open server ignored them and let the client in. Anonymous clients (no credentials) are unchanged and still root. A program's NKey is now checked, so a key with no registered program cannot log in, in any mode.
- **Program-scoped requests must ask for their reply on the caller's own inbox.** `api.programs.register` answers only a reply under `_JOIN.`, a confirmation only under `_INBOX.<program>.`, and every `api.p.<program>.*` request only under `_INBOX.<program>.`; anything else is dropped unanswered with a log. `program.Run`, `program.Attach` and the worker SDK already dial that way. A raw client calling these subjects must dial with `nats.CustomInboxPrefix("_INBOX.<program>")` (or `_JOIN` to register).
- **With `nats_user` set, anonymous NATS clients now connect, as a restricted join user.** They used to be refused. The join user may only publish `api.programs.register` and subscribe to `_JOIN.>`, so it reaches nothing else. Clients that log in with `nats_user` are unaffected.
- **Programs now log in as their own NKey users, in open mode too, with only the permissions their manifest derives,** guardrails against mistakes rather than isolation (see the first note). A program that calls the global `api.workflows.register` or `api.runs.*` must switch to the scoped `api.p.<name>.*` subjects first, or those calls stop working once it runs on this release. Plain anonymous clients (the CLI, the console, the bridge, workers) are unchanged in open mode: anonymous is still root.

### Added

- **`program.ErrRelayUnavailable`.** `program.Run` and `program.Attach` return it when no dagnats control plane answers the program relay (a server older than v0.0.42, or one running without its NATS API), so a host can test for it with `errors.Is` and tell its operator to upgrade or start the server.
- **Registration works on a `nats_user` (required-auth) dagnats (#885).** A registered program gets an NKey user with `program.PermissionsFor` its manifest, derived on every node from the stored manifest. Each node loads the users from the `programs` bucket at start, watches the bucket, and reloads its own NATS options on every change. The registering node reloads before it replies, and `program.Run` retries its first dial for up to 10 seconds on an authorization error while other nodes catch up. A reload re-authorizes connected clients: an unchanged program stays connected, and a removed or replaced key is disconnected. The `auth_mode_unsupported` refusal is gone; in required mode a join key is required.

### Security

- **A request can no longer turn dagnats' reply into a root write (#885).** NATS checks no permission on a reply subject, and dagnats answers as root, so a request with a reply-to of `$KV.programs.<x>`, `$JS.API.STREAM.PURGE.<stream>` or another program's inbox had root write there; an anonymous client could store a record with no key or name in `programs` and crash every node's NATS user set. Registration, confirmation and every program-scoped endpoint now answer only a reply under the caller's own inbox. Independently, a malformed programs record is skipped with a log rather than applied, the user set's load and watch run under a recover, a failed reload is retried in full on the next change, and a pending registration provisions nothing (streams are created on confirm) and cannot be re-registered with the same join key for a minute after it expires.
- **A program cannot learn another program's sticky consumer name (#885).** Next and ack on `STICKY_TASKS` are granted by name, and a NATS wildcard matches only a whole token, so the 128-bit random name is the capability. A program has no consumer list or names on `STICKY_TASKS`, and its create filter is pinned to its own task types; a test pins both. Like every program permission this is a guardrail, not isolation (see the first upgrade note).
- **A program must prove it holds its key before it gets a NATS user or changes its manifest (#885).** Registration arrives over an anonymous connection and only names a public key, so a new registration is held pending for 60 seconds with an NKey user that may publish nothing but `api.programs.confirm.<key>`. The program logs in with its key, NATS's own NKey challenge, and confirms there; only then does it get its permissions. A manifest change of a registered program is applied only on that confirmation, so knowing a program's public key no longer lets anyone re-provision it or widen its manifest. An unconfirmed registration expires, refunds its join-key use and frees the name. `program.Run` confirms automatically.

### Changed

- **A program's update needs a join key only to widen its reach (#885).** Since 0.0.42 every change beyond `Version` re-checked the join key that admitted the program, so a short-lived or single-use key blocked every later release that added a task type. Now an update is authenticated by the program's own key (proof of possession): growth within its own prefix (task types, workflows, its own streams and buckets) needs no join key, even once the admitting key is revoked. A new protocol or a new read of another program's bucket needs a join key in that request whose names cover it, and spends a use; otherwise it is refused `join_key_required_to_widen`, naming what widened. Clash, version, budget and destructive-change checks are unchanged. The join key gates widening as a guardrail for trusted programs, not as isolation (see "Run only trusted programs" above, [#909](https://github.com/danmestas/dagnats/issues/909)).

## [0.0.42] - 2026-11-01

### Upgrade notes

- **Upgrade the dagnats servers before the programs.** A program built on this release sends its step events, journal records, checkpoints, signals and inputs through the engine relay (`api.p.<name>.*`), which only a v0.0.42 server answers. Against an older server, `program.Run` fails at start with `ErrRelayUnavailable` rather than stalling. Native workers and the bridge are unchanged.
- **A program's signals are named `<program>.<name>`,** including signals a person sends to a program's step through the API (`dagnats run signal --program <name>` adds the prefix).
- **`@dagnats/bridge` ships as `dagnats-bridge-0.0.42.tgz`** on this release.
- **A program's worker publishes its live output and logs in its own namespace (#885).** `PutStream` from a worker started by `program.Attach` or `program.Run` now goes to `stream.p.<program>.<run>.<step>`, and its log lines to `logs.p.<program>.<run>.<step>.<attempt>.<iteration>`. A subscriber following a program's step must use the new subject. `<program>` is the first segment of the step's task type. The dagnats API (`GET /runs/{id}/logs`, including `follow=1`) reads both shapes, and the `examples/log-offload` archiver does too. Native workers, the bridge and their subjects are unchanged.
- **Programs may no longer write `checkpoints`, `signals`, `submissions`, `leases` or `triggers`, or another program's `trigger_types` or directory entries (#885).** A program's worker reaches its step's checkpoint, signals and agent inputs through the engine (see Security). A program that called `RegisterTriggerType` must name its trigger types `<program>.<rest>`. **A program's signals must be named `<program>.<rest>`:** `SendSignal` and `WaitForSignal` from a program refuse other names, and a human or operator signalling a program's step through the API must use that name (e.g. `notify.approved`). A program's worker keys its `workers`, `services` and `worker_status` entries as `<program>.<id>`; listings are unchanged.

### Security

- **A program can no longer read another program's results or forge its steps (#885).** A program's NATS permissions drop `history.>` and `journal.>` publish, the `workflow_runs` bucket, and reads of the `WORKFLOW_HISTORY` and `AGENT_JOURNAL` streams. Its worker sends step events and journal records to the engine on `api.p.<name>.events` and `api.p.<name>.journal.append`, and reads its journal through `api.p.<name>.journal.view`; the engine serves each only for a step whose task is under `<name>.` and only with that step's current dispatch nonce, and requires a journal record's dedup id to be that step's own. A node relays at most 8 step-event requests and 16 others in flight per program and refuses past that, so a long journal replay cannot starve a program's step events. Relayed step events must carry dispatch identity; `legacy_step_events` never applies to them. `program.Attach` turns this on (`worker.WithEngineRelay`); native workers with full credentials publish directly as before. A relayed worker no longer reads `workflow_runs`, so its cancelled-run fast-skip is off; cancels still arrive on the cancel subject.
- **A program can no longer touch another program's checkpoints, signals or agent inputs, or spoof its output (#885).** A program's NATS permissions drop write access to the `checkpoints`, `signals`, `submissions`, `leases` and `triggers` buckets; `trigger_types` is writable only under the program's own `<name>.` keys; and live output and logs are publishable only under `stream.p.<name>.>` and `logs.p.<name>.>`. The worker reaches its step's checkpoint on `api.p.<name>.checkpoint` and its agent inputs on `api.p.<name>.inputs`, both served only for its own step and current dispatch nonce, and sends and reads signals named `<name>.*` on `api.p.<name>.signal`: a send only to a run the program has a step in, a read only with its own current dispatch in that run, so a program sharing a run with another can neither read nor forge its signals. A relayed `WaitForSignal` polls every 250ms instead of watching the bucket, within its own share of the relay bound. Every relay op validates what reaches a store assertion and runs under a recover, so a program request cannot crash the node; an inputs transition applies to the stored submission, never the program's body. With no dagnats answering the relay, `program.Run` and `program.Attach` now fail at start with `natsutil.ErrRelayUnavailable` instead of attaching a worker whose runs would stall at running, and a relayed publish that finds no control plane logs an error naming it and NAKs the task for redelivery.

### Added

- **`dagnats run signal --program <name>` names a signal in a program's namespace.** A step a program runs waits only on signals named `<program>.<name>` (#885), so `--program notify approved` sends `notify.approved`; a name that already carries the prefix is left alone. The CLI, REST and HTTP-bridge docs say how to signal a program's step.
- **Programs get a scoped control plane: `api.p.<name>.workflows.register`, `runs.start`, `runs.get` and `runs.cancel` (#885).** A program's NATS permissions already allow publishing under `api.p.<its name>.>`, so these work for a program logged in as its own NKey user, which the global `api.workflows.register` and `api.runs.*` do not. Register refuses a definition that reaches outside `<name>.` anywhere: its name, any step's task type, a sub-workflow target, and `wait_for_event` and `cancel_on` event types. Planner steps are refused outright until the engine confines their run-time fragments. It also refuses a workflow the operator's control-plane policy grants or lets promote, because a grant names a workflow, not a definition. Start refuses a workflow outside the prefix. Get and cancel answer another program's run exactly as they answer a run that does not exist. `runs.cancel` is new on NATS; until now only REST could cancel a run. `Manifest.Workflows` is now optional documentation: any name under the prefix may be registered at runtime.

### Fixed

- **No NATS control-plane request can crash the server.** Every `dagnats-api` handler, global and program-scoped (`api.p.<name>.*`), the cluster-health endpoint and program registration now run under one recover: a panic, from a bug or from an assertion caller input reached, is logged with its subject and stack and answered with `{"error", "kind":"internal"}` (registration: `{"error"}`) instead of killing the process. The hostile-body test now covers the `api.p` routes and registration.
- **A registered program can register again with a changed manifest.** Every new build was refused with `manifest_changed`, because the whole stored manifest was compared, `Version` included, and so was any added task type, workflow, stream or bucket. Now the same public key with a changed manifest is re-admitted. A change to `Version` alone is recorded and returns the stored Grant. Anything else is checked as a new registration would be, against the other programs: protocol clash, version range, and the budget with the program's new totals. The record is then updated with a compare-and-set and the new streams and buckets are provisioned. Changes that would destroy data the program holds are still refused with `manifest_changed`, and the detail names the change and says it needs an operator: removing a stream or bucket, changing a stream's subjects, capping a stream or bucket below the bytes it holds, or lowering a stream's `MaxAge` or a bucket's `TTL` or `History`. An update spends no join-key use, but a change beyond `Version` is refused once the join key that admitted the program is revoked, expired or removed, or would not cover a protocol root the change declares. A different key is still `name_taken`. Updates of one program provision in the order they commit. A provisioning failure part way puts back the record and then, unless a newer registration has replaced it meanwhile, the configs the existing streams had; a newer registration's streams are left alone.
- **A program that made its streams before registering is no longer charged for them twice.** The budget counted such a stream once as existing usage and again at its declared size, so a migrating program that fit was refused with `budget_exceeded`. A program's own declared streams and buckets are now counted once, through its Grant. An existing stream whose subjects differ from the manifest, that holds more than its new size, or whose `MaxAge` (or a bucket's `TTL` or `History`) the manifest would tighten, is refused rather than rewritten. `program.Provision` now keeps the fields of an existing stream or bucket that the manifest does not own, such as `Discard`, `MaxMsgs`, `DenyDelete` and `MaxValueSize`, instead of resetting them to defaults.

## [0.0.41] - 2026-11-01

### Upgrade notes

- **Upgrade every node that serves the NATS control plane.** Before this release, an `api.workflows.register`, `api.runs.start` or `api.runs.get` request with an empty name crashed the dagnats process; any client able to publish those subjects could take a node down.
- **Singleton admission now fails closed.** A singleton start that can't read or update its lock is refused and redelivered rather than admitted; a lock bucket outage longer than about 5.6 minutes dead-letters those starts. Lock keys that aren't valid KV keys, or start with `h.`, are now stored hashed, so a lock held under such a key across the upgrade is looked up under its new form.
- **`@dagnats/bridge` ships as `dagnats-bridge-0.0.41.tgz`** on this release.

### Fixed

- **A NATS control-plane request with an empty name no longer crashes the server.** `api.workflows.register` with no workflow name, `api.runs.start` with no workflow, and `api.runs.get` with an empty body each reached an assertion inside the handler and panicked the whole dagnats process, so any client able to publish those subjects could take a node down. They now reply with an `error`, and `POST /workflows` with no name answers 400 instead of a recovered panic. A test sends empty, `null`, `{}` and malformed bodies to every control-plane endpoint and checks the server keeps answering.
- **A singleton workflow can no longer be admitted twice.** When several starts of a singleton raced, a start that found the lock held but could not load the holder's run treated the lock as stale and took it, and so did every start whose lock read or write failed. Two runs then ran side by side; on a 3-node cluster, 2 of 6 concurrent starts were admitted in 2 of 3 trial runs. Admission now refuses the start on any lock error and the start is retried. If the lock bucket stays unavailable for longer than the retry schedule (about 5.6 minutes), the start is dead-lettered and `run status` reports the run not found. A lock whose holder is not saved yet counts as held for two minutes, since admission claims the lock before the run's first save. In cancel mode the old run is cancelled only once the lock has moved; the lock records the run it displaced, so a start interrupted between the move and the cancel cancels it when redelivered, and a failed cancel publish is retried instead of only logged. A singleton key value that is not a valid KV key (an e-mail address, a value with a space, an empty segment such as `a..b`) is now stored under a stable digest (`h.` plus its SHA-256), so such keys work. Valid keys keep their exact form, so locks held across the upgrade still match, except a key that itself starts with `h.` (a workflow named `h`): it is hashed too so it can never take another key's lock, and a lock it holds during the upgrade is not seen by the new form. A lock error no retry can fix fails the run, and the run shows the reason. Lock reads also go through the stream leader now, and so do reads of sticky bindings, idempotency keys (API starts and HTTP triggers), input submissions, and the worker-token fallback used by revoke. A replica that had not applied a write could otherwise send a hard-sticky step to another worker, start a duplicate run for a retried idempotent request, reject a duplicate submission as not found, or report a just-minted token unknown to revoke.

## [0.0.40] - 2026-10-31

### Upgrade notes

- **Program registration works on an open-auth dagnats only.** On a server with a NATS client login (`nats_auth: required`), `api.programs.register` refuses with `auth_mode_unsupported` until NKey user binding lands (#885).
- **The sticky consumer is now durable and replicated.** A Go worker built on this release creates a randomly named durable sticky consumer, reaped 5 minutes after its worker stops pulling; workers on older SDKs keep their ephemeral one until rebuilt.
- **`@dagnats/bridge` ships as `dagnats-bridge-0.0.40.tgz`** on this release.

### Added

- **Programs register themselves: `program.Run` and `api.programs.register`.** `program.Run(ctx, prog, program.OptionsFromEnv("notify"))` reads `NOTIFY_DAGNATS_URL`, `NOTIFY_SEED` and `NOTIFY_JOIN_KEY`, creates the program's NKey at the seed path on first start (the seed never leaves the process), registers over an anonymous connection on the `_JOIN` inbox prefix, dials as the program with its `_INBOX.<name>.` prefix, and attaches. A refusal comes back as `*program.ErrRefused{Code, Detail}` before any stream or consumer exists; the codes are `request_invalid`, `name_invalid`, `name_taken`, `manifest_changed`, `protocol_clash`, `protocol_not_allowed`, `join_key_invalid`, `join_key_exhausted`, `budget_exceeded`, `version_incompatible` and `auth_mode_unsupported`. dagnats verifies the join key, reserves one of its uses before committing and refunds it if registration then fails, so a key limited to N uses admits at most N programs even under concurrent registrations. It claims the name in the new `programs` KV bucket (first come, first served), sizes the program's streams and buckets against the store budget, checks the manifest's `Dagnats` version range, provisions them, and returns the Grant. Restarting with the same key and manifest returns the stored Grant and spends no use. With no NATS client login configured, a join key is optional; with a login, registration is refused `auth_mode_unsupported` until programs get NKey users. Run returns a `*program.Running`: `Stop` makes no control-plane request, and `Done()` fires with the reason when the connection closes for good, so a host can exit and let its supervisor restart it. The program connection reconnects forever with jittered waits. `Options.NATSOptions` are applied before Run's own options, so they cannot replace the inbox prefix or login, and a `ClosedHandler` among them is chained. A protocol that would reach another program's subjects, in either direction, is refused `protocol_clash`; a join key limited with `--names` may only declare protocols whose root its glob covers (`protocol_not_allowed`), and sizes larger than the store budget are refused rather than overflowing.
- **`program.Manifest.Reads` grants read-only access to other programs' KV buckets (#885).** Each entry is a full bucket name under another program's prefix (for example `tools_registry`); the program can open, get and watch it but not put, delete or purge. Own-prefix entries and engine buckets are rejected by `Validate`. An entry for a bucket nobody owns grants nothing usable.
- **Program join keys: `dagnats program join-key create|list|revoke` and `/v1/programs/join-keys`.** A join key is the credential a program will present to register itself (#885); this change adds the keys, and registration that uses them comes next. Keys live in the new `join_keys` KV bucket and are shaped like worker tokens: `djk_{id}_{secret}`, shown once on create, with only a SHA-256 of the secret stored and compared in constant time. A key is reusable and unbounded by default; `--names <glob>` limits the program names it may register, `--uses N` caps registrations, and `--expires` (e.g. `24h`, `7d`) bounds its life. Revoke is immediate through the store's watched cache. The REST routes use the `DAGNATS_BRIDGE_TOKEN` admin gate, as `/v1/tokens` does. A use is spent by KV revision compare-and-set, so concurrent registrations never take a key below zero.

### Fixed

- **Starting a workflow right after registering it no longer fails with "workflow not found" on a cluster.** The API and the engine read `workflow_defs` with a KV direct get, which any replica may answer. A follower that had not yet applied an acknowledged registration answered not-found: on a 3-node R3 cluster, between 1 and 11 of every 1000 register-then-start pairs missed. Definition reads now go through the bucket's stream leader (`natsutil.LeaderReadKV`), which has applied every acknowledged write. This also fixes the flaky `TestMultiProcessCluster_JournalFollowResumesAcrossNodeLoss`.
- **Journal replay tests no longer fail with "fenced by another claim".** `startBlockedTool` waited for an absolute record count, which the claim and calls before the stalled tool (or an earlier iteration's records) already met, so it could return before the stalled tool's intent and entry landed. The takeover's claim then raced those appends and was fenced. It now waits for the tool function to signal that it is parked. This hit `TestReplay_NewAttemptRerunsSafeCallsAndModelButKeepsUnsafeOutcomes` and the iteration-1 cases of `TestReplay_Matrix` and `TestReplay_UnsafeSideEffectAtMostOnceAcrossCrashPoints`.
- **`TestPurgeKVBucketBefore_PerKeyContexts` no longer deletes its fresh key on a slow run.** It wrote the fresh key, then purged everything older than 30ms by the local clock, so a run that took longer than 30ms between the write and the purge aged the fresh key past the cutoff. The test now purges before the fresh key's own server-stamped creation time and checks that both the oldest and the newest old keys are gone.
- **Ordered-consumer reads wait until the replaced consumer has actually left the stream.** The delete in `natsutil.OrderedConsumer` polled consumer info until it answered not-found. nats-server sends that answer as soon as a consumer being deleted is marked closed, while the stream still counts it until the consumer is removed. When nats.go's own delete of a replaced consumer won the race, the read could return while the stream still held that consumer. The delete now polls the stream's consumer name list, which is updated when the consumer is removed. This fixes the flaky `TestConsumerLeak_HistoryReadReleasesItsConsumer` and the rare `TestConsumerLeak_OpenAndReadReleaseTheirConsumer` failures left after #864.
- **Tasks a stopping Worker had buffered but not started now reach a live worker promptly.** Stop discarded the messages nats.go had already buffered for each consumer, up to a pull batch of 500, so they waited out AckWait (5 minutes by default). A task waiting for a `WithConcurrency` slot was NAK'd while the stopping Worker's pull could still be open, and the redelivery could land back in that pull and strand the same way. A delivery that reached a Worker after Stop began was NAK'd straight back to it, over and over, burning delivery attempts. Stop now drains each consumer, holds those messages until its subscription is gone from the server, then NAKs them so they redeliver once, to a live worker. Elastic (`WithPartitions`) consumers keep the old behaviour, because pcgroups reports no drain to wait on.
- **Sticky routing to a Worker survives a restart of the NATS node holding its sticky consumer.** The per-Worker sticky consumer was ephemeral, which on the Limits-retention `STICKY_TASKS` stream means one replica placed on any node. When that node restarted, the consumer was lost, `Consume` never recreated it, and the Worker logged `no responders` and missed heartbeats until it was restarted itself. The consumer is now durable, with the stream's replica count, a random name, and a 5-minute `InactiveThreshold` that reaps a dead Worker's consumer. Elastic (`WithPartitions`) member consumers were already replicated, because `TASK_QUEUES` is a work-queue stream.

## [0.0.39] - 2026-10-31

### Upgrade notes

- **A bridge `poll` may name its `worker_id`.** `sdk/ts` sends it automatically while its `connect` stream is open, so a crashed TS worker's tasks are now redelivered within seconds instead of after AckWait. A `worker_id` owned by another token answers `409 worker_id_owned`; one with no open connection on that bridge is accepted unbound as before.
- **`@dagnats/bridge` ships as `dagnats-bridge-0.0.39.tgz`** on this release. The `lake` module's latest tag is `lake/v0.2.0`.

### Added

- **The lake can supersede a committed part, for lode's compaction and retention.** `lake.Supersede(ctx, store, commit, by, at)` writes a create-only `part-<stem>.json.superseded` record beside the part's commit. The record holds the commit with the new `SupersededBy` field, the stem of the part that now holds its rows (empty when retention dropped them), and `WrittenAt` set to when the part stopped being live. `lake.ListCommitted` lists superseded parts in the new `Listing.Superseded` instead of `Commits` and leaves them out of `Overlaps`. A supersede record whose part is gone is not rejected. Superseding a part again to the same successor returns the stored record; naming another successor is an error. It writes through `lake.RecordStore`, which every `writer.Store` satisfies. `lake/writer` is unchanged.
- **`dagnats-mcp-duckdb --lake-dir` adds a view per lake table, reading only live parts.** Point it at a lake root, a local path or `s3://bucket/prefix`, and each `<program>/<table>` becomes a view named `<program>_<table>`. A view reads the parts that have a commit record (`part-<stem>.json`) and no supersede record (`part-<stem>.json.superseded`), so a writer's orphan part is never read, and a part lode has compacted or dropped stays out even while its file exists. Views are refreshed before every query, so a compaction shows in the next one. A table with no live part, a name outside the lake's naming rules, and a name a telemetry view holds get no view. The read lock covers the lake dir too, and the row cap applies. The five telemetry views are unchanged, and without the flag there are no lake views.
- **A bridge worker's claims are released as soon as its connection drops (#873).** A crashed worker's task used to wait the full AckWait (5 minutes by default) before NATS redelivered it. `poll` now accepts `worker_id`: the worker must hold an open `connect` stream under that id on the bridge, owned by the polling token by the same rule as connect (else `409` with code `worker_id_owned`); an id with no open connection on that bridge is accepted unbound, with a warning and a `bridge.poll.unbound_worker_id` count, and redelivers after AckWait as before. The bridge records the connection on each claim, and when the stream closes it Naks every claim of that connection still unresolved, so the task is redelivered within seconds. Resolved and fenced claims are skipped; a reconnect under the same id keeps its new claims, because the release is keyed on the connection instance; a close from a token that no longer owns the id releases nothing. A poll without `worker_id` is unchanged. The release and a resolve that ends a claim exclude each other per claim, so a task is never both completed and redelivered. The fast release needs the connect and the poll to reach the same bridge. `sdk/ts` `poll` sends the Connection's worker id automatically while its stream is open.

### Fixed

- **`make build-release` names artifacts after the `v*` release tag.** With the lake module's own `lake/v*` tag on the same commit, `git describe --tags` returned `lake/v0.1.0`, so `VERSION` broke the tarball paths. The Makefile's version lookups now match `v*` only.
- **`TestWatchTriggers_BoundedCatchUp` no longer times out on a loaded machine.** It wrote 10,001 KV entries and read 10,000 back one round trip at a time, so its wall time grew with CPU starvation until the 30s insert deadline ran out. The catch-up cap is now a per-Worker field defaulting to 10,000, and the test proves the cap with 11 entries and a cap of 10.

## [0.0.38] - 2026-10-31

### Upgrade notes

- **`Continue` with a wait is refused on a step that is not an `agent_loop` step.** The Go SDK's `Continue` returns `protocol.ErrWaitRequiresAgentLoop` and the bridge answers `400 wait_requires_agent_loop`. Such a wait never woke the step: it sat until its AckWait and was then refused as committed. Code that relied on it should complete the step or move it to an `agent_loop`.
- **`lake` is tagged on its own** as `lake/v0.1.0`, the module programs such as lode depend on for `lake/writer`.
- **`@dagnats/bridge` ships as `dagnats-bridge-0.0.38.tgz`** on this release.

### Added

- **The bridge's `inputs.place` action places a step's queued inputs (#848).** `{"action":"inputs.place","mode":"steer"|"follow_up"}` answers `200 {"inputs":[{"request_id","mode","content"}]}` (`{"inputs":[]}` when none, never 204; any other mode is `400 {"code":"invalid_mode"}`). It claims the journal on first use and runs the same code as the Go SDK's `PlaceInputs`, now `journal.Placer` (compare-and-swap claim, `input.placed` append, unanswered fallback). A delivery gets each placement once, a redelivery of the same iteration gets the earlier placements back once, and the placed inputs settle to `done` when the iteration commits. `sdk/ts` gains `ctx.inputs.place(mode)`.
- **`lake/writer` is exported, with a storage seam, so other programs write the lake (#868).** lode writes Parquet parts and commit records under its own program prefix with the writer dagnats uses, so `lake.ListCommitted`'s `Rejected` and `Overlaps` checks and dagnats-mcp-duckdb hold over every program's data. `writer.New(store, program, cfg)` returns a writer scoped to one program and table: it writes only under `<program>/<table>/`, and any other key panics. `writer.Store` has two methods. `Put` creates a key and fails with an error matching `fs.ErrExist` when the key exists; a store without conditional writes may check first and must document the race. `Get` fails with `fs.ErrNotExist` when the key is absent. A commit is a Put of the part, then a Put of its record, with no rename, so it works on S3. The writer stays correct when two Puts race, because a part's and a record's keys come from the batch's content: two writers only meet on a key when they hold the same batch. `writer.LocalStore` stores to a local directory and links each file into place, so its Put is atomic and create-only. A date whose rows encode past `writer.PartBytesMax` (64 MiB) is split into several parts, each with its own commit, at stream sequence boundaries; `Append` refuses a row that alone would encode past it. `lake.PartitionKey`, `lake.DecodeCommit` and `Commit.Key` are new. `Writer.Flush` takes a context, and the root moved from `Config` into the store.

### Fixed

- **A bridge `load_checkpoint` called first now reads the journal's state.** On a journal step whose earlier iteration committed state, `load_checkpoint` before any other journal action answered `{"source":"payload","state":null}` (the stale dispatch state), so a client that loaded first started fresh; after `journal.view` it answered the journal's. It now opens the claim's journal first when the step already has journal records, so the source is `journal` whichever call comes first. A step with no journal records is not claimed.
- **A `continue` with a `wait` on a step that is not an `agent_loop` step is refused.** The bridge answered 200 and the step looked parked, but the engine has no wake for it, so it waited out its AckWait and was then refused as already committed. The bridge now answers `400 {"code":"wait_requires_agent_loop"}` and leaves the task claimed; the Go SDK's `Continue` returns `protocol.ErrWaitRequiresAgentLoop`. The engine marks agent-loop dispatches with a new `agent_loop` field on the task payload; a payload without a state cap (an older engine) is not refused. `sdk/ts` maps it to the non-terminal `WaitRequiresAgentLoop`.
- **A cluster node no longer panics at startup when one bucket lookup goes unanswered.** In a cluster only a stream's leader answers `STREAM.INFO`, so a lookup sent while that stream elects a leader gets no reply. The startup binds of `workflow_runs`, `workflow_defs` and the other buckets the API service, orchestrator and config watcher open were single 5 s requests, and `NewSnapshotStore` panicked on the timeout (`workflow_runs bucket not found: context deadline exceeded`). The optional buckets silently stayed unbound on the same timeout. `natsutil.BindKeyValue` now re-sends an unanswered lookup with the provisioning retry bounds, and a missing bucket still returns at once. The 3-process cluster test now waits for every node's own health endpoint before it proceeds. It used to check only the first node, whose count of nodes up includes a peer that has opened its NATS routes but then died in startup. That is how the flaky `TestMultiProcessCluster_JournalFollowResumesAcrossNodeLoss` ran on two nodes, killed one of them, and lost quorum.

## [0.0.37] - 2026-10-31

### Upgrade notes

- **The bridge now caps request sizes.** A resolve body over 8 MiB answers `413 body_too_large`, a journal record over the server's `max_payload` answers `413 record_too_large` (it used to be an untyped `500`), and a `continue` on a journal step is now checked against `loop_state_max_bytes` like a plain step. A bridge worker that sent larger state or bodies than these limits needs to shrink them or raise `loop_state_max_bytes`.
- **`@dagnats/bridge` ships as a release asset,** `dagnats-bridge-0.0.37.tgz`, not on npm.

### Added

- **The bridge's `continue` accepts a `wait` (#847).** `{"action":"continue","output":...,"wait":{"delay_ms":N,"until":"<RFC 3339>","input":true}}` parks the step durably, as the Go SDK's `Continue(..., Delay, Until, UntilInput)` does: the wait rides the `step.continue` payload (and a journal step's commit record) and the engine schedules it, so a non-Go agent worker no longer holds a task slot while idle. A negative `delay_ms` or zero `until` answers `400 {"code":"invalid_wait"}`. With `wait.input` set while a submission is already queued, nothing is parked or acked and the answer is `409 {"code":"inputs_queued"}`; the task stays claimed so the worker can place the inputs and continue without the wait. The check is now `inputs.Store.RefuseIfQueued`, shared with the Go SDK (`worker.ErrInputsQueued` is `inputs.ErrQueued`). `sdk/ts` gains `ctx.continue({output?, state?, wait?})` and the non-terminal `InputsQueued` and `InvalidWait` errors.
- **The bridge refuses oversize loop state and request bodies with a typed `413`.** A `checkpoint` over the task's `loop_state_max_bytes` (256 KiB by default) was accepted and only failed at `continue`, with an untyped error. Both now answer `413 {"code":"state_too_large","max_bytes":N,"bytes":M}`, and the `continue` check applies to journal steps too. A journal append (or other resolve) whose record exceeds the server's `max_payload` answers `413 {"code":"record_too_large","max_bytes":N}` instead of an untyped 500. A resolve body over 8 MiB, the largest `max_payload`, answers `413 {"code":"body_too_large"}` instead of being buffered whole. The HTTP bridge reference now says a checkpoint is durable only once a later `continue` commits it.
- **A poll item names its `task_type` and carries its `dispatch_nonce`.** One poll can ask for several task types, so each item now says which it came from. `dispatch_nonce` is read by the same code as the journal claim's, so a client has the claim's dispatch identity before its first journal call; it is omitted when the dispatch had none.
- **`sdk/ts`: a TypeScript client for the HTTP bridge (#851).** `@dagnats/bridge` (Node 22.19 or later, ESM, no runtime dependencies, `.d.ts` included) wraps `connect` (the heartbeat SSE stream, reconnecting with bounded backoff and stopping on any 4xx), `poll`, `resolve` and `logs`, each with an `AbortSignal` and a bounded default timeout, and a `TaskContext` per polled task (`PollItem` carries `task_type` and `dispatch_nonce`): `complete`, `fail` with `failure_type` and `retry_after_ms`, `checkpoint`, `loadCheckpoint`, `heartbeat`, `stream`, `journal.view` and `journal.append`. Errors are told apart by status and body, so `Fenced` (`409 {"code":"fenced"}`) is not `RunCancelled` (`409`, plain text), and `Stale`, `Committed`, `RestartLimit` and `NotProvisioned` follow the `410` and `503` codes; `isTerminal(err)` says whether to stop. `@dagnats/bridge/journal` implements the ADR-026 replay rules over a `Log` (`Journal<M>`, `BridgeLog`, `MemoryLog`) and is tested against `journal/testdata/replay`. It ships as a release asset, `dagnats-bridge-<version>.tgz`, which `make build-release` builds into `dist/` and lists in `SHA256SUMS`; it is not published to npmjs or GitHub Packages. A CI job (`sdk-ts.yml`) typechecks, builds, packs and tests it on Node 22.19 and 24 against an in-process dev server.
- **The `program` package: the contract for programs on a shared dagnats.** A program declares a `Manifest` (name, task types, workflows, streams, buckets, protocols); its name is the prefix root of everything it owns. `Validate` checks a manifest without NATS. `PermissionsFor` derives the NATS permission set for the program's NKey user: every subject the worker SDK and a micro service use, the program's own subjects, reads and consumers on its own streams and buckets (which the host creates with `Provision`), and subscribe on `_INBOX.<name>.>` only, so no program can read another's task bodies or replies. `LoadOrCreateKey` generates the program's NKey; the seed is written once, mode 0600, and only the public key leaves the process. `Attach` takes a connection dialed with `nats.CustomInboxPrefix(program.InboxPrefix(name))` (it panics otherwise), calls the program's `Start`, and serves its handlers, each under a recover so a panicking handler fails its task instead of the process. Self-registration (`program.Run`) and server-side users follow in later releases. `examples/program-min` serves one task over a permission-restricted user.
- **A leafnode listener with a user/password login, and user/password leaf remotes.** `leaf_port` (`DAGNATS_LEAF_PORT`, `0` and off by default) opens a listener other servers dial as leaf nodes, bound to `leaf_host` (`DAGNATS_LEAF_HOST`, `127.0.0.1` when unset, never all interfaces by default). It always requires `leaf_listen_user` and `leaf_listen_password_file`, and dagnats refuses to start without them, because a linked leaf shares every subject and stream. The listener works in embedded cluster mode; `leaf_remotes` stays excluded there. On the dialing side, `leaf_user` and `leaf_password_file` log in to leaf remotes with a plain user and password, so a dagnats leaf can link to a dagnats hub without operator-mode creds; they exclude `leaf_credentials`. dagnats warns at start when a leaf's client port is open to the network with no `nats_user`, since a client there shares every subject of the hub, and when `leaf_host` is `0.0.0.0` or `::`, since the leaf login travels without TLS. Nothing changes while the new keys are unset.

### Fixed

- **Test clusters retry when a reserved port is taken.** `dagnatstest.StartTestCluster` and the natsutil provisioning race fixture reserved ports by binding and closing them, so another process could take one before its node bound it; nats-server then served clients without a route listener and logged nothing, and readiness waited its full timeout. Each node now captures its fatal log, a failed bind is detected at once, and the cluster restarts on fresh ports, up to three attempts, as the journal conformance fixture already does (#865).
- **A bridge worker's own token passes the API token gate.** With `DAGNATS_API_TOKEN_FILE` set, every HTTP request had to carry the API token, so a bridge worker presenting its `DAGNATS_BRIDGE_TOKEN` or a minted worker token got a 401 before the bridge saw it. On the bridge's worker routes the gate now also admits a token the bridge accepts, and the bridge checks it as before. A bridge in dev mode (no `DAGNATS_BRIDGE_TOKEN`) accepts nothing through the gate, so the API token still guards it.

## [0.0.36] - 2026-10-31

### Upgrade notes

- **Drain agent journal steps before upgrading workers** (let in-flight agent steps finish). An in-flight agent step whose attempt was recorded by an older SDK, with a fresh tool call at a position a prior attempt's unsafe call held, is replayed under the new positions on a redelivery after the upgrade: that call runs again, under a new key.
- **`worker.(*Worker).Start` now returns an error.** Code that calls `w.Start()` as a statement still compiles, but drops the error; check it, since a consumer that cannot be set up no longer panics.

### Added

- **`jetstream_domain` names the embedded server's JetStream domain** (env `DAGNATS_JETSTREAM_DOMAIN`, unset by default). A dagnats running as a leaf node with its own JetStream, such as a laptop that works offline, sets a domain so the hub it links to can reach its streams as `$JS.<domain>.API` (`jetstream.NewWithDomain(nc, "e-mac")`) while the hub's own `$JS.API` stays the hub's. Local clients and dagnats itself keep using plain `$JS.API`. The value must be one NATS token (no dots, spaces or wildcards); anything else fails config load.
- **HTTP bridge clients can apply the agent journal's replay rules themselves (#849).** A poll item now carries its delivery identity, `delivered` and `stream_seq`: the values in the journal claim the bridge writes for it. A new resolve action, `journal.view`, answers `{"claim", "records"}`: the task's claim and the records of its iteration written before it, the input the Go SDK replays from; a task another claim has replaced gets `409 fenced` instead, from `journal.view` and now from `journal.read` too. `journal.Journal.Resync` reports that fence to a Go caller without writing. The wire-protocol reference gains "Replay rules for clients", and `journal/testdata/replay/` holds JSON fixtures that the Go SDK's `Tool` and `Model` are tested against, for clients in other languages to run.
- **`lake` module: the file layout and Parquet writer of the shared analytics store.** `github.com/danmestas/dagnats/lake` is its own module (pure Go). The writer (internal to the module) buffers events and writes them as `<root>/<program>/<table>/dt=<event date>/part-<sha>.parquet`, then a `part-<sha>.json` commit record after the part, so `lake.ListCommitted` trusts only whole parts; a crash between the two leaves an ignored orphan. Part names are the hash of their bytes. `event_id`, `event_time`, `stream_seq`, `schema_version` and `payload` are reserved columns on every row, and a declared column that is missing or mistyped in an event is NULL. The writer is not exported: only the archive program writes, so it will live in this module. Local roots only.
- **The bridge enforces the restart limit for bridge workers (#850).** A journal step claimed 5 times with no journal record between the claims now fails with `restart_limit` instead of being redelivered forever, as it already did for Go workers (ADR-028). The worker sees `410 {"code":"restart_limit"}` and the step's retry policy takes over. Set the limit with `Bridge.SetRestartLimit(n)` or `DAGNATS_BRIDGE_RESTART_LIMIT` (default 5). `worker.RestartLimitMax` is now exported.
- **A Go worker heartbeats while a handler runs.** It sends `InProgress` on the task message every half AckWait of the consumer that delivered it (including a `WithAckWait` override), and stops before the final ack or NAK and before `Pause`'s delayed NAK. A handler that outlived AckWait (5 minutes by default; 5 s on `WithPartitions` consumers) used to be redelivered and run a second time unless it called `ctx.Heartbeat()`, which still works. The heartbeat stops when the run is cancelled, when `Stop` abandons the handler after its drain timeout, and at the task's max run time, past which the worker logs a warning and lets AckWait redeliver the task. The default is one hour (`worker.WithHeartbeatMax` on `NewWorker`); `worker.WithMaxRunTime(d)` on `Handle` sets it per task type, up to 30 days. Long waits should prefer `ctx.Pause(name, d)`, which holds no worker.
- **A worker does not run one task message twice.** A redelivery that arrives while the message still runs in the same worker (a `WithConcurrency` lane can receive one) is skipped with no ack or NAK, so the running handler's outcome settles it. A redelivery that arrives within two AckWaits after the worker acked the message (queued behind the run in a lane of one, or resent after a lost ack) is acked without running. A NAK'd message runs again as usual. The check is per worker.

### Changed

- **`worker.(*Worker).Start` returns an error** instead of panicking when a consumer cannot be set up (stream missing, permission denied, orphan cleanup failing). It stops what it already started before returning, so the Worker is stopped and a retry needs a new one. Programmer errors (no handlers, colliding task types) still panic. A bare `w.Start()` statement still compiles; check the error to catch the failure. The embedded server's `Run` and `dagnatstest` now report it.

### Fixed

- **Ordered-consumer reads no longer leave a consumer behind.** nats.go creates an ordered consumer's server-side consumer when it opens, replaces it on every `Fetch`, `FetchBytes`, `FetchNoWait` or `Next`, and deletes the replaced one from a goroutine nobody waits on. So every journal, log, trace and metrics read briefly held two consumers, and a process that exited right after a read kept the old one until the one-minute inactivity threshold. `natsutil.OrderedConsumer` now deletes each replaced consumer before the fetch returns, and each delete waits until the stream no longer holds the consumer. That wait matters because nats-server answers a delete that races another delete of the same consumer with success before the consumer is removed. This also fixes the flaky `TestConsumerLeak_OpenAndReadReleaseTheirConsumer`.
- **The journal conformance suite's three-node cluster no longer fails with "server journal-N not ready".** The fixture reserved each route port by binding and closing it, so another process, such as an outgoing connection drawing it as its ephemeral source port, could take the port before the node bound it. With logging off, nats-server reports that bind failure nowhere and serves clients without a route listener, so the readiness check waited its full 10 s and failed. The fixture now captures the node's fatal log, detects the failed bind immediately and restarts the cluster on fresh ports, up to three attempts.
- **The console opens workflows whose names contain a slash** (`acme/support-ticket`), including a name that itself ends in `/run`: only a POST to a trailing `/run` starts a run, and a GET always shows the detail page. Contributed by @calionauta (#836).
- **A fresh tool call in a new attempt no longer reuses a prior unsafe call's idempotency key** (affects v0.0.32 through v0.0.35, since agent journal tool replay shipped). A new attempt numbered its fresh calls from 0 without skipping the positions the prior attempt's unsafe intents held, so a fresh call could run under the key `{run}.{step}.{iteration}.{call}` of a call whose effect may already have happened, and a service deduplicating on the key dropped the real effect: a second `send` after an interrupted one, or a different call at a prior unsafe call's position. A redelivery of such an attempt could also answer the interrupted call with the fresh call's result. Fresh calls in a new attempt now skip every position a prior attempt's unsafe intent holds in the iteration. `dagnats journal check` accepts an unanswered unsafe intent once a higher attempt wrote to the iteration, and reports it when that attempt ran the same call (name and canonical input) afresh instead of honouring it. The idempotency key is the same on every delivery of an attempt; a fresh call's key can differ between attempts.

### Security

- **`dagnats-mcp-duckdb` takes `klauspost/compress` v1.20.1** (was v1.18.3), past the fix for GHSA high-severity integer overflow and out-of-bounds write in its s2 decoder (fixed in v1.18.7).

## [0.0.35] - 2026-10-30

### Upgrade notes

- **`dagnats-mcp-duckdb` release tarballs for macOS now need macOS 13 or later** (was 11). Linux tarballs and the main `dagnats` binaries are unchanged.

### Added

- **`dagnats-mcp-duckdb` reads an S3 data dir.** `--data-dir s3://bucket/prefix` uses the AWS credential chain. `--s3-endpoint` points it at an S3-compatible store (R2, Garage, Tigris), with credentials from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_REGION`. The first S3 use downloads DuckDB's signed `httpfs` extension.
- **`worker.WithConcurrency(n)` runs up to n tasks of one type at once on each of its consumers (#842).** A Worker used to run one task of a given type at a time, so one long `digest.wait` window or slow agent turn held up every other task of that type. Pass it to `Handle`: `w.Handle("digest.wait", h, worker.WithConcurrency(16))`. The default stays 1, one at a time. n applies per consumer lane: the pull consumer, the sticky consumer, each `WithGroups` group and each `WithPartitions` member each run up to n, just as each runs one today. n is capped at `worker.ConcurrencyMax` (256), and `Stop` waits for all running tasks as before. With n above 1, tasks of that type no longer finish in delivery order. `HandleSingleton` types refuse it.
- **`server.Server.NATSURL()` reports the embedded NATS client URL** once the server is ready, so an embedder using a random port (`NATSPort = -1`) no longer has to probe for a free one.

### Changed

- **`dagnats-mcp-duckdb` moves to the official DuckDB driver,** `github.com/duckdb/duckdb-go/v2`. The release tarballs for macOS now need **macOS 13 or later** (was 11), the minimum the driver's prebuilt DuckDB library is built for. Linux tarballs are unchanged.
- **Its queries can read only the data dir.** Once the views exist, file access is locked to that path or prefix: reading other files, writing, attaching another database or lifting the lock is refused.

### Fixed

- **An HTTP bridge long poll ends soon after its client leaves or the server stops.** It used to hold the fetch for the whole `timeout_ms` (up to 60 s), which also delayed server shutdown. The poll now waits in one-second slices and checks its request between them. It also returns as soon as any task is available instead of waiting to fill `max_tasks`.
- **`dagnats-mcp-duckdb` enforces its row cap whatever the query says.** It used to skip the cap whenever the query text contained `LIMIT` anywhere: in a comment, a column alias, or a larger `LIMIT`. Queries are now wrapped in a capped subquery, and a second stacked statement is refused. CI now runs this module's tests.

## [0.0.34] - 2026-10-30

### Added

- **Optional logins for a dagnats other local users can reach.** By default dagnats' NATS client port and HTTP API accept any local process, under any user account.
  - `nats_user` with `nats_password_file` (`DAGNATS_NATS_USER`, `DAGNATS_NATS_PASSWORD_FILE`) requires that login on the client port and the WebSocket listener. dagnats' own engine and embedded workers log in with it automatically. CLI commands and outside workers put it in their URL: `nats://user:password@host:4222`.
  - `api_token_file` (`DAGNATS_API_TOKEN_FILE`) requires `Authorization: Bearer <token>` on every HTTP request except `/health`, `/health/cluster` and `/ready`. That includes the console, the HTTP bridge and trigger routes, so a browser or bridge worker needs a proxy that adds the header.
  - Both read their secret from a file, trimmed. A file readable by other users logs a warning.
  - With neither set, nothing changes.
  - **Not covered:**
    - The NATS monitoring port (`monitor_port`), which shows connection names, subjects and streams to anyone who can reach it. Leave it unset, or keep it on a port only you can reach. dagnats warns when it's set alongside `nats_user`.
    - Cluster routes, which need `nats_cluster_auth_token`. dagnats warns when routes are set without it.
    - The separate `dagnats-api` binary.
    - Logins passed in `DAGNATS_NATS_URL`: visible in the process environment.

## [0.0.33] - 2026-10-29

### Added

- `nats_host` (`DAGNATS_NATS_HOST`) sets the client listener's bind address. In leaf mode it was always `0.0.0.0`, which exposed the unauthenticated client port to the network; set `127.0.0.1` to keep it on the machine. The default is unchanged.

### Changed

- **A tool that returns plain text now fails with a clear error.** `Tool` names the tool and says its output is not JSON, instead of an opaque marshal error. `ToolFunc` and the docs say to encode text with `json.Marshal`.

### Fixed

- **A follow-up sent while the model was thinking is no longer lost on a redelivery.** When a delivery placed an input and died before committing, `PlaceInputs` on the redelivery returned nothing, so the handler never saw the input. It now returns the iteration's recorded placements first, then any new ones, the way `Tool` and `Model` return recorded results.
- **The durable-agent handler example places follow-ups at the start of the turn after a final answer.** It used to place them after its checkpoint, so they never reached the history.

### Docs

- A guide to durable agents.

## [0.0.32] - 2026-10-22

### Upgrade notes

- **Upgrade engines before workers**, as for 0.0.31. A worker on an older engine keeps working, but on an agent loop's first iteration it falls back to numbering attempts by delivery count, so the iteration-0 durability fix below needs the engine upgraded first.
- **Crash redeliveries no longer use up retry budget.** Every new dispatch now carries its attempt number, starting at 1, instead of the worker counting NATS deliveries. A worker that crashes repeatedly is stopped by `restart_limit` for journal steps, or by the step timeout otherwise. A step with neither was unbounded before as well.
- **Journal handles are single-goroutine.** A handler that runs a model's parallel tool calls must issue them through the journal one at a time.

### Added

- **Tool and model replay in the agent journal.** `j.Tool(ctx, call, Safe|Unsafe, fn)` records the call's intent and result, and `j.Model(ctx, fn)` records each model response. After a crash or takeover a recorded result is reused. An unfinished unsafe call is not rerun: the model gets an `interrupted` result carrying the call's idempotency key. A retry after a failure reruns safe calls and model calls, and keeps a prior unsafe call's outcome.
- **Crash-loop guard.** `worker.WithRestartLimit(n)` (default 5) fails a journal step with `restart_limit` after that many consecutive claims of one iteration with no progress. A run retry resumes from the journal.
- **Inputs, steering and durable waits.** `POST /runs/{run}/steps/{step}/inputs` (and `api.inputs.*`) sends a running agent a `steer` or `follow_up` input, idempotent by `request_id`, with status, long-poll and withdraw. `Continue(out, worker.Delay(d) | worker.Until(t) | worker.UntilInput())` waits without holding a worker. Inputs are capped at 256 KiB. A new `submissions` bucket is added.
- **Journal stream.** `GET /runs/{run}/steps/{step}/journal` pages a step's journal, and `follow=1` streams it as SSE, resuming from any sequence with `Last-Event-ID`.
- **The journal over the HTTP bridge.** New `journal.append`, `journal.read` and `load_checkpoint` resolve actions. Once a bridge worker has claimed, `complete`, `fail`, `continue` and `pause` commit to the journal before publishing.
- **Durability verification.** A crash-point matrix (`e2e/durability`) runs in the test suite, and a seeded chaos soak (`DAGNATS_CHAOS=1`, `make test-chaos`) runs nightly and on the `chaos` PR label.

### Changed

- `agent.loop.iteration` is removed; it was declared but never emitted. A journal commit with `action: continue` marks each iteration.
- The `checkpoints` bucket keeps entries for 30 days, applied in place on restart.

### Fixed

- **A redelivery on an agent loop's first iteration no longer wedges the run.** The worker numbered the redelivery as a new attempt, so the engine dropped the winning worker's continue.
- **A continue accepted while its step was still queued is no longer lost** if the engine dies before publishing the next task.
- **A stalled worker and its replacement can always be told apart**, including after a dispatch resend: a claim now carries the task message's stream sequence and delivery count, and a newer delivery of a message fences an older one.
- **Journal reads, the journal and logs streams, span reads and several CLI commands no longer leak NATS consumers.** Each left one behind, and after about 300 journal runs claims failed at the server's limit of 1,000 consumers per stream.
- **Journal reads retry** when the stream briefly has no leader or JetStream is temporarily unavailable, instead of failing.
- A retried `Complete`, `Continue` or `Fail` after a commit whose publish failed now republishes the stored commit, from both the Go SDK and the bridge.
- A handler that hit its own fenced journal append no longer hands the task back to the stalled worker.

## [0.0.31] - 2026-10-21

### Upgrade notes

- **Upgrade engines before workers.** A worker from this release on an older engine still works: it detects the old engine and also writes agent-loop state to the `checkpoints` bucket. The reverse is not covered.
- **Workers and bridge clients built before this release keep working.** Their lifecycle events carry no dispatch identity, and the new engine setting `legacy_step_events` (env `DAGNATS_LEGACY_STEP_EVENTS`) accepts them by default, logging a warning at startup. Turn it off once every worker is upgraded. While it is on, a duplicate `step.continue` from an old worker can still advance an agent loop twice.
- Workers using the HTTP bridge need no change: the bridge stamps the new fields itself.

### Added

- **Agent journal.** A handler that calls `tc.Journal()` gets a fenced, append-only journal for its step on the new `AGENT_JOURNAL` stream (30-day retention, 4% of the store budget). Every append is checked against the journal tail its writer last saw, so a worker whose claim lapsed (a stalled worker whose task was redelivered) can no longer write, commit or complete. An iteration commits as one record, and a worker that crashed after committing has its lifecycle event republished instead of the turn re-run. `dagnats journal check <run>` audits a run's journal against its history. Opting in must be fleet-wide per task type. Known limit: on an agent loop's first iteration, a crash between commit and publish repeats that turn (ADR-026).
- **Idempotent child runs.** `api.runs.spawn` and the Go SDK's `ControlPlane.StartRun` take an optional key (`worker.WithSpawnKey`); a repeated spawn with the same key returns the existing child run instead of starting another.
- **Cancellation reaches running handlers.** Cancelling a run ends `tc.Context()` for every handler still working on it, and `Heartbeat()` returns `worker.ErrRunCancelled`. The engine signals on `dagnats.cancel.{runID}`; because that signal is at-most-once, `Heartbeat()` also checks run state. Handlers should pass `tc.Context()` to their model and tool calls.
- ADRs 025–029 describe the durable-agent design.

### Changed

- **Agent-loop state is committed with `Continue`.** `Checkpoint` now buffers state and `Continue` carries it in the `step.continue` event; the engine stores it with the run in the same save that advances the iteration and hands it to the next iteration and to any retry. State is capped per step by `loop_state_max_bytes` (256 KiB by default); `Continue` fails over the cap. `Checkpoint(nil)` clears it. Over the HTTP bridge, a `checkpoint` resolve is buffered for the next `continue`, and the next poll's task carries the state.
- **`loop_delay` survives an engine restart.** It is scheduled on `SLEEP_TIMERS` instead of an in-memory timer.
- The `checkpoints` bucket keeps entries for 30 days, applied in place on restart.

### Fixed

- **A crash between `Checkpoint` and `Continue` no longer repeats an agent turn.**
- **A duplicate `step.continue` no longer advances an agent loop twice** and starts two workers.
- **A stalled worker can no longer complete or fail a step after another worker took it over.** `step.continue`, `step.completed` and `step.failed` carry the iteration, attempt and dispatch nonce of the task they answer, and the engine drops events for any other dispatch (counted in `engine.step_events.rejected`). Message IDs now include the iteration, so a later iteration's completion is no longer deduplicated as a repeat of an earlier one.
- A spawn event handled twice (a redelivery after an engine crash) no longer resets a child run that had already started; an existing child is left alone, or has its first step queued if that never happened.
- A step-timeout watchdog still fires for an agent loop after its first iteration.
- In a cluster, an event for a step that one engine still sees as queued (another engine is applying its `step.started`) is accepted when its dispatch nonce matches, and a late `step.started` for a dispatch the step has left no longer cancels a pending retry.

## [0.0.30] - 2026-10-19

### Changed

- **A workflow's `OutputSchema` is now enforced.** When a run would complete, the output of each terminal step (one no other step depends on) that finished with output is validated against it; a mismatch fails the run with the violation (path and reason) as the failing step's error and a `workflow.failed` event. A schema that cannot be parsed is rejected at register time. Workflows without an `OutputSchema` behave as before.

### Fixed

- **A step is no longer stranded when the engine dies while dispatching it.** The engine saves a step as queued before it publishes the step's task (or schedules a sleep timer or registers a wait-for-event waiter). If it died in between, the run stayed `running` with a step no worker would ever receive, and redelivering the event did not help because the step already looked dispatched. The dispatch save now marks the step as not yet sent and a second save clears the mark once the publish lands, so each dispatch costs one extra snapshot write. Any later event for the run, including the redelivered one, and the reconciler's periodic pass send every step still marked again. A task that is still queued from the first publish, or that a worker has already started, is not sent a second time.

## [0.0.29] - 2026-10-19

### Fixed

- **`dagnats-engine` and `dagnats-api` no longer scale a replicated cluster down to one replica.** They read `DAGNATS_NATS_JETSTREAM_REPLICAS` like `dagnats serve`, and with `0` or unset they derive the factor from the cluster they connect to (5 or 3, by placing a throwaway stream, or 1 outside a cluster). A cluster that still refuses three replicas after about 40 seconds, as a booting one can, fails startup and names `DAGNATS_NATS_JETSTREAM_REPLICAS` instead of falling back to one replica. Separately, provisioning never lowers the replica count of an existing stream or bucket: a lower factor, from any binary or from `nats_jetstream_replicas`, keeps the existing count and logs a warning. Reduce replicas with the `nats` CLI if you mean to.
- **`workflow delete` no longer misses a running run whose active-run marker is gone.** The guard now also scans the run index for the workflow's unfinished runs and counts a run that either source reports. The scan reads at most the newest 10,000 runs; past that the delete is refused with the count given as "at least N" (`total_is_lower_bound: true` in the REST 409 body), and `--force` / `force=true` is needed.
- **A run whose pinned definition was deleted can be cancelled.** `workflow.cancelled` used to fail with "pinned to workflow def version ... which no longer exists", go to the dead-letter stream, and leave the run `running`. The run and its unfinished steps are now marked cancelled from the run snapshot, its event waiters, task and run concurrency slots, singleton lock, approval tokens and active-run marker are released as on a normal cancel, and its child runs are cancelled. Later events for that run (a sleep timer firing, a late step result) are dropped instead of dead-lettered.

## [0.0.28] - 2026-10-19

### Changed

- **`cron.backfill` now replays missed fires.** Each cron fire records `<trigger-id>.last_run_at` in `trigger_state`, and when the trigger service starts, a `backfill: true` trigger fires once for every matching minute since then, oldest first, up to 100 per trigger. The flag used to be stored and ignored.
- **Subject-trigger `debounce` now takes effect.** A burst of messages inside `period` starts one run, with the last message's payload, once `period` passes quietly; `timeout` caps how long a window can keep extending. The block used to be validated and ignored, so every message started a run. The orchestrator fires the debounce timers, so `dagnats serve` and `dagnats-engine` both handle them.
- **`triggers`, `trigger_state`, `signals`, `checkpoints` and `concurrency_runs` are provisioned by `SetupAll`.** `dagnats-engine` and `dagnats-api` now create them too, instead of depending on `dagnats serve` having run first.

### Fixed

- **Buckets created outside `SetupAll` were single-replica in a cluster.** The five buckets above and `console_audit` now use the cluster's replication factor and appear in `/health/cluster` (`console_audit` on nodes that have created it). Existing deployments are upgraded in place on restart. Buckets passed to `SetupAll` through `WithKVBuckets` also get the replication factor, and one that names a bucket `SetupAll` already provisions is left as provisioned.
- `dagnats dlq replay <seq>` looks the entry up directly, so sequences beyond the oldest 100 replay instead of being reported as not found.
- `dagnats trigger test` accepts flags before or after the cron expression.
- Top-level `dagnats --help` lists every command and its real subcommands.
- `POST /v1/ci/validate` always includes `valid`, including `"valid": false`.
- The bridge poll error no longer says grouped task types can't be polled; it names the overlapping work-queue consumer and points to `worker_group`.
- Nil functional options no longer panic in `worker.NewWorker`, `Worker.Handle`, `worker.Typed` or `httpclient.New`; they are skipped.
- An HTTP trigger whose `workflow.started` publish runs past `timeout_ms` now answers `504 workflow_timeout` instead of `500`.
- `workflow-schema.json` no longer lists `version` as required. `Validate` never required it, and runs are pinned by definition hash, not by version.

- **A malformed workflow definition is an error, not a crash.** `workflow validate`, `workflow register` and the API panicked on a def with no name, a step with no ID, a task-type step with no `task`, or a `map` step with no `config`. They now report what is missing.
- **An incomplete `cancel_on` entry is rejected when the def is validated.** An entry with no `match`, or a match missing `left`, `op` or `right`, used to pass validation and then panic the engine every time a run of that workflow started. `match.op` must be `eq` and `match.right` must be an `input.` path, since cancel waiters are resolved against the run input; anything else could never match. The JSON schema now describes `cancel_on` entries.

### Documentation

- The docs site, README and engineering docs were audited against the code and corrected throughout. New pages: Clustering and Coordination Leases.
- `llms.txt` is now generated from the docs site (an index of every page plus a curated header), `llms-full.txt` no longer drops text or leaks template markup, and CI validates both on every PR.
- New docs site landing page. The site now shows the real release version.

## [0.0.27] - 2026-10-19

### Added

- **Coordination leases over NATS request/reply** (ADR-024). Downstream
  services can now elect a leader or split shard ownership through four
  new subjects: `api.leases.acquire`, `api.leases.renew`,
  `api.leases.release` and `api.leases.owner`. Leases live in a new
  `leases` KV bucket. The NATS server enforces each lease's TTL (1s to
  10m), and the key's KV revision is the fencing token. renew and release
  return `kind: "lost"` when the caller's revision is no longer current.
  The server republishes every change on `dagnats.lease.changed.<key>`
  (acquired, renewed, released, expired), once per change even in cluster
  mode. Leases need nats-server 2.11 or newer. On an older server dagnats
  still starts, and the lease subjects reply `kind: "unsupported"`. See
  "Coordination leases" in `docs/wire-protocol.md`.
- **Forward a request to a lease's owner** (ADR-024). `api.leases.forward`
  takes `{key, payload, timeout_ms}`, looks up the key's holder, and
  requests `dagnats.lease.inbox.<holder>.<key>` with the lease revision in
  the `Dagnats-Lease-Fence` header. Owners refuse a stale fence by
  replying with `Dagnats-Lease-Reject: stale`; forward then re-reads the
  lease and tries the new owner if it moved. Failures are explicit:
  `no_owner`, `owner_unavailable` and `busy` (the request was not
  processed), `owner_timeout` (it may have been), or `reply_too_large`
  (it was, but the reply does not fit). `timeout_ms` is 100 to 30000.
- **`/health/cluster` reports real cluster state.** It now lists member
  nodes (route connected, JetStream meta leader, caught up, lag), counts
  live nodes (`nodes_up` of `nodes_expected`), and reports per-stream
  `in_sync` from the replicas themselves. The stream and bucket lists
  come from `natsutil`, so the nine provisioned streams and every bucket
  are covered, and an unreachable one is named under
  `jetstream.unavailable` instead of failing the whole report. Each
  report names the answering node (`node`); caught-up and lag are
  reported only by the meta leader.
- **`api.cluster.health` on the NATS control API** returns the same
  report, for callers that only talk to dagnats over NATS.
- **`nats_cluster_port` / `DAGNATS_NATS_CLUSTER_PORT`** sets the route
  listener port (default 6222), so several nodes can share a host.
- A three-process cluster test (`make test-cluster-e2e`, CI job
  `Cluster E2E`) kills a node and checks a second workflow completes.

- `nats_cluster_host` (`DAGNATS_NATS_CLUSTER_HOST`) sets the route listener's bind address, which was always `0.0.0.0`. The default is unchanged.

### Changed

- **`/health/cluster` status semantics.** It used to report optimistic
  numbers and could not go degraded from node loss. It now returns 503
  when replicated streams or buckets lose quorum, and stays 200 (with the
  names under `jetstream.degraded`) when only single-replica assets are
  unreachable, so a per-node load-balancer check keeps the survivors in
  rotation.
- **`TELEMETRY`, `STICKY_TASKS` and `TRIGGER_HISTORY` use the cluster's
  replication factor.** They were single-replica in a cluster, so losing
  the node that held one made it unavailable. Existing deployments are
  upgraded in place on restart.
- **Startup provisioning shares one time budget** (30s standalone, 3
  minutes in a cluster) instead of a fresh one per resource, and
  `--die-with-parent` is armed before startup so a killed spawner cannot
  leave a server stuck in startup.
- **Config load rejects a bad `nats_cluster_port`** (out of range, or
  equal to another listener's port).

### Fixed

- Cluster nodes starting together no longer stall for up to minutes provisioning streams and KV buckets. On nats-server 2.15, an update of an R3 stream whose create is still electing a leader leaves both requests unanswered; replicated resources are now created first and updated only if they already exist.

- KV key listings could hang forever if the nats.go watcher stalled. A listing now abandons a watcher that delivers nothing for 10 seconds and retries with a fresh one, up to three attempts.

- A clustered node could exit at startup with "no suitable peers for placement" when the meta leader had not seen enough peers for an R3 stream yet. That error (10005) is now retried like a missing meta leader, and the pause between provisioning attempts backs off from 500ms to 4s.

- `GET /runs/{id}/logs` with no `attempt` now resolves a step that hasn't started yet to attempt 1, the subject its first attempt writes to. A follow attached early used to wait on attempt 0, which nothing writes.

- Multi-step runs could wedge at `running` in cluster mode even though their history recorded every step, and sometimes `workflow.completed`. Each node's engine consumes the same history stream, so consecutive events of one run are handled on different nodes. Run snapshots were read with a KV direct get, which any replica may answer, possibly from before the last write, and saved with an unconditional put. An engine holding an older snapshot overwrote a newer one, erasing a finished sleep step (the run never completed) or a completed run. Snapshot reads now go to the stream leader, and every save of a loaded run is a compare-and-set on the revision it was read at. On a conflict the event is handled again from a fresh read, after a short jittered backoff. To make that safe, dispatching ready steps now saves their state once, with every publish, timer and waiter after that save, so a lost save never leaves a step queued but never dispatched, and one failed publish or timer no longer stops the steps dispatched with it. A running run with ready steps still pending (a start, or a detached sub-workflow step, whose dispatch save was lost) is now dispatched when `workflow.started` is handled again, instead of being skipped. A lost ReleasePending save is retried from a fresh read.

- A task slot (`MaxTaskConcurrency`) could be freed twice when a step's completion was handled twice, or taken twice when a retried step was published again, so the limit drifted. `concurrency_tasks` now records which steps hold a slot (`<run_id>/<step_id>`), and taking or freeing a slot the step already holds or has already freed does nothing. Values still in the old counter form read as no holders, so a limit can over-admit once for tasks in flight across the upgrade.

- A cluster with `nats_cluster_auth_token` set never formed. Nodes required the token on routes they accepted but did not send it on routes they dialed, so every route was rejected and startup failed with "cluster quorum did not form". The token is now added to every route URL that has no credentials of its own.

- A revoked worker token could briefly authorize again. If the token store's KV watch delivered the mint event after `Revoke` had already cached the revoked record, the older event overwrote it until the revoke event arrived. Cache updates now apply only when their KV revision is newer.

- Clustered nodes now keep the same NATS server name across restarts. It was derived from the process ID, so every restart joined the cluster as a new JetStream peer and left the old name behind as a replica that never came back. The default is now `<cluster>-<hostname>-<cluster port>`, and `nats_server_name` (`DAGNATS_NATS_SERVER_NAME`) overrides it. Nodes upgrading from an earlier version change name once.

- An HTTP trigger request whose client hangs up while the run is still being started now answers 499 `client_closed`, the same as a hang-up while awaiting the response, instead of 500 "failed to publish trigger".
- **Cluster start no longer stalls on a dropped JetStream request.**
  The quorum wait gave its first `AccountInfo` probe the whole 60s
  budget, so a probe sent before the meta leader was elected was never
  retried; probes now time out after 2s and are retried. Stream and
  bucket creation also retries on timeouts and "JetStream system
  temporarily unavailable" (JetStream error 10008) instead of aborting
  startup; other errors still fail at once.
- **The `worker_tokens` bucket keeps its replication factor.** Starting
  a node reset the bucket to a single replica; it now binds to the
  bucket `SetupAll` provisioned.
- Stream and bucket creation errors name the stream or bucket.

### Documentation

- Route TLS is not supported yet; `docs/production.md` says so and
  recommends a private network or tailnet.

## [0.0.26] - 2026-10-17

### Changed

- **Time spent paused counts toward a step's timeout** (#743). `Pause`
  keeps the step running, and a resumed task now continues the
  attempt's timeout rather than starting a new one. Retried attempts
  already behaved this way; a first attempt got a fresh timeout on each
  resume only through the redelivery numbering fixed below. A step that
  pauses repeatedly (a polling loop, say) needs a `Timeout` covering
  its whole run, pauses included.

### Fixed

- **`dagnats init` scaffolds a workflow that validates.** The
  `$schema` editor hint it writes was rejected as an unknown field by
  `workflow validate` and `workflow register`, as were the
  `agent-loop` and `log-offload` examples. `$schema` is now accepted
  and ignored.
- **Workflow JSON accepts duration strings** such as `"timeout": "30s"`
  everywhere a duration appears: step and workflow timeouts, retry
  delays, agent-loop, sleep, approval and wait-for-event settings,
  `cancel_on`, rate limits and trigger debounce. Integer nanoseconds
  still work and are what dagnats writes back. A Go type that embeds
  `dag.WorkflowDef` (or another of these types) now inherits its
  `UnmarshalJSON`, so it needs its own to decode its extra fields.
- **An unknown step `type` is an error, not a crash.**
  `workflow validate` and `workflow register` panicked on a typo such
  as `"type": "agentloop"`; they now report `unknown step type`.
- **A step's timeout fires even when its task keeps being redelivered**
  (#743). Each redelivery of a task (its worker died or stopped
  extending its claim) reported a new attempt and restarted the step's
  timeout, so such a step never timed out and its run read "running"
  indefinitely. The timeout now runs from when the current attempt
  first started: a redelivery, or a paused task resuming, re-arms it
  only for the time left. A retry the engine schedules still gets the
  full timeout.
- **Docs match the code again.** The CLI reference gains the nine
  commands it was missing (`trace`, `metrics`, `singleton`, `service`,
  `trigger-type`, `demo`, `observe`, `sidecar`, `completion`) plus
  `workflow delete`, `run count` and `trigger fire`. The workflow
  schema reference and `workflow-schema.json` now put agent-loop
  settings under `config` (there is no `loop` key) and list the step
  types and fields they were missing. The config pages show the real
  `http_addr` default (`127.0.0.1:8080`) and document `max_memory_bytes`,
  `nats_ws_port`, `nats_ws_no_tls` and the console, bridge and
  build-log variables. Pages that described step timeouts as NATS
  `AckWait`, or retries as a NAK of the task message, now describe the
  engine's watchdog and retry timers. The README's builder sample and
  several handler samples compile again.

## [0.0.25] - 2026-10-17

### Added

- **Cron sleeps can name their timezone** (#750). `cron_timezone` sets
  a fixed IANA zone, validated when the def is registered.
  `cron_timezone_input_path` reads the zone from the run input at
  dispatch, so one def can wake each run at 09:00 in its recipient's
  zone; a missing or unknown zone there falls back to UTC with a
  logged warning. Zone data is now built into the binary, so named
  zones also resolve in minimal images (the Docker image ships no
  zoneinfo), for cron triggers' `timezone` as well.

### Changed

- **A cron sleep with no zone is evaluated in UTC, not the server's
  local zone** (#750). The same def used to fire at different instants
  depending on the host's `TZ`. On a host not running in UTC, existing
  cron sleeps now wake at a different wall-clock time: `0 9 * * 1` on
  a server in US Central time used to mean 09:00 Central and now means
  09:00 UTC. Set `cron_timezone` to keep the old wall-clock time.

### Fixed

- **A malformed cron expression is an error, not a crash** (#740). An
  empty comma item (`0,,30 3 * * *`) or an expression over 256 bytes
  panicked the cron parser, taking the server down when a trigger def
  or cron sleep carrying it was validated, and again on every restart
  that re-read it. Both now return an error.

## [0.0.24] - 2026-10-02

### Fixed

- **A heartbeating HTTP worker keeps its task past 5m30s** (#741). The
  bridge dropped a claimed task from its in-flight map 5m30s after the
  claim, even while the worker heartbeated, so the next claim's sweep
  made every later `heartbeat`, log upload or `complete` answer
  `404 task not found`, and NATS redelivered the task to run again.
  Every action that extends the claim (`heartbeat`, `stream`,
  `checkpoint`, `send_signal`, `wait_signal`) now restarts that window,
  so only a worker that stops extending its claim loses the task.

## [0.0.23] - 2026-10-01

### Fixed

- **Cancelling a run withdraws its tasks from HTTP workers** (#737).
  - **Queued tasks:** a task still queued when its run was cancelled used
    to be handed out by `POST /v1/tasks/poll`, possibly minutes later, run
    to the end, and show its step as completed under the cancelled run.
    The bridge now drops such a task when a poll draws it, as native NATS
    workers already did.
  - **Claimed tasks:** every resolve action on a claimed task of a
    cancelled run (`heartbeat` included) answers `409 Conflict` with
    `run cancelled` and withdraws the task, so a worker knows to stop and
    nothing it reports is recorded. Go workers on `sdk/httpclient` get
    `httpclient.ErrRunCancelled`.
  - **Engine:** a `step.queued` or `step.started` that arrives after its
    run has finished no longer moves the step. Before, such an event
    could flip a cancelled step back to queued or running.

## [0.0.22] - 2026-09-30

### Fixed

- **Step metadata reaches workers again** (#732). Since 0.0.14 the engine
  published tasks without `StepDef.Metadata`: the dispatch path that copied
  it (#450) was replaced in #652 and the copy was lost, so
  `TaskContext.Metadata()` was empty for every worker, and a `jobs:`
  workflow's `ci.job` (#728) never arrived. Every dispatch now carries it,
  including timer-driven retries and the dead-letter body. The HTTP bridge
  also returns it: `POST /v1/tasks/poll` tasks gain `metadata`, omitted when
  the step has none.

## [0.0.21] - 2026-09-30

### Added

- **A GitHub-Actions-shaped `ci.yml`** (#728): `on:`, `jobs:` with
  `needs:`, and `steps:` of shell `run:` commands, alongside the existing
  `checks:` shape, which compiles exactly as before. Each job compiles to
  one step with task `<task_namespace>.job` in worker group
  `<task_namespace>`, where the namespace comes from the caller; the job
  itself travels as JSON in `Metadata["ci.job"]`. `on:` is returned,
  normalised but uninterpreted, so the caller decides when a workflow
  runs. Secrets are referenced by name only (`${{ secrets.NAME }}` as an
  entire env value, bound to an env var of the same name) and scoped as in
  Actions: workflow and job secrets reach every step, a step's secret only
  that step. No other expressions are accepted. A `jobs:` spec rejects
  YAML aliases, duplicate keys and malformed env var names. A spec that
  has both `jobs:` and `checks:` now gets that one diagnostic in place of
  its other `checks:` diagnostics. Unsupported Actions keys such as `runs-on`,
  `uses`, `if` and `strategy` are reported as unsupported rather than as
  typos, and every diagnostic carries a line and column. `POST
  /v1/ci/compile` and `/v1/ci/validate` accept `task_namespace` and return
  `on`. In the Go SDK, `ci.CompileYAMLWith` takes the namespace;
  `ci.CompileYAML` is unchanged.

### Changed

- **Dependencies:** `github.com/nats-io/nats.go` 1.54.0 (#727) and
  `github.com/mark3labs/mcp-go` 1.1.1 (#726).

## [0.0.20] - 2026-09-23

### Breaking / behavior changes

- **Go 1.27.1 is now the minimum toolchain** (was 1.26.2, and 1.26.1 for
  the `dagnats-mcp-duckdb` module). This raises the required Go for
  anyone importing the SDK packages. It also collapses four different
  versions that had drifted apart: CI tested on 1.26.2 while the
  published container image built its binaries on 1.27, the
  mcp-duckdb release builder used 1.26-bookworm, and a local `go build`
  used whatever was installed. Tests, the container, and the release
  builders now all use the same toolchain, and the 1.26 series was six
  patch releases behind upstream.

### Fixed

- **A grouped step that failed once was never retried, and its run never
  ended** (#721). Retries are re-published by a timer, and the timer
  rebuilt the task subject without the worker group, so every retry of a
  grouped step landed on the ungrouped subject, where no grouped worker
  listens. The step timeout then scheduled another retry to the same
  wrong subject, leaving the run `running` indefinitely. This affected
  rate-limit and concurrency retries, `retry_after`, exponential/fixed
  backoff retries, and the sticky soft-fallback. Retries now reuse the
  exact subject the first dispatch was published on. Runs already stuck
  this way recover on their own after upgrading: the next step-timeout
  retry is published to the grouped subject and claimed normally.

### Added

- **Worker registrations record the worker groups they drain** (#719),
  as `worker_groups` in `GET /v1/workers`, so a consumer can answer "who
  serves group G" and show capacity per group. Previously every
  registration carried no group, so a grouped worker that was actively
  draining its group appeared attached to nothing. Go SDK workers report
  the groups they were started with. Bridge workers can name a
  `worker_group` on `POST /v1/workers/connect`, validated exactly as a
  poll's group is; if they omit it, the registration records the
  token's group scope rather than claiming the ungrouped queue.

## [0.0.19] - 2026-09-22

### Fixed

- **`dagnats clean`'s scheduled `--older-than` run could purge nothing while
  the run index grew unbounded.** On 2026-09-19 a production outage's retry
  storm wrote 353,614 `workflow_runs` KV entries and 513,001
  `WORKFLOW_HISTORY` messages in under an hour. The scheduled cleanup job
  (age-only, 7-day floor) ran on time and reported success — but every one
  of those records was hours old, so nothing qualified and nothing was
  purged. dagnats then walked that oversized run index on every scheduler
  tick until it stopped firing triggers entirely for 80 minutes, at 176% CPU
  and 550MB RSS, with no code change and no stream backlog to explain it —
  purging the streams did nothing, only draining the KV bucket did. Age and
  count are orthogonal failure modes; `--older-than` only ever guarded the
  first. `clean` now also enforces a count ceiling (`--max-keep`, default
  50,000) on the "runs" category after every age/full clean, whether or not
  the age pass found anything — the exact case a retry storm produces. It
  purges server-side via the same `WithPurgeKeep` mechanism `--keep` already
  offered by hand, skips work-queue streams so live un-acked tasks are never
  evicted, and is on by default so existing deployments get the fix from a
  binary upgrade alone, with no change needed to the scheduled job's command
  line. Pass `--max-keep=0` to disable it.

### Changed

- Dependency bumps: `nats-server` and `mcp-go`.

## [0.0.18] - 2026-09-18

### Changed

- **A worker token's 403 now explains itself** (#711). Refusals used to
  say only `task type "X" not permitted for this token`, which reads as
  "that work isn't for me" when the usual cause is a scope that matches
  nothing. The message now names the requested task type and the
  token's scopes, says plainly when a token has no task types at all,
  and flags the common near miss: `task_type_prefixes` entries match a
  whole task type or a namespace the type continues after a `.`, not a
  text prefix, so `dantest-` never matches `dantest-puzzles.<id>`. For
  a near miss it suggests the scope that would work, taken from the
  requested type. The worker-group 403 names the token's group scope
  too. The field's real semantics are now documented where it's
  defined and in the wire-protocol docs; the field is not renamed.

## [0.0.17] - 2026-09-16

### Fixed

- **`dagnats status` rendered a grouped consumer's task type with the
  group sentinel attached** (e.g. `greet.=fast` instead of `greet`), for
  consumers whose durable name is not self-describing so the filter
  subject is parsed instead. Display only; introduced with #704's
  encoding.
- **The Audit page showed stale events on a busy deployment** (#698).
  Its key listing truncated to the *oldest* entries while the renderer
  walked the result backwards for newest-first, so once the bucket
  passed the 2,000-key cap the page displayed old activity while
  presenting it as recent.
- **Worker-token, service, trigger-type and audit listings could omit a
  live entry** (#698) when a concurrent write replaced that key's only
  revision, the same `kv.ListKeys` watcher-snapshot race fixed for the
  worker directory in #699. These listings now enumerate from the
  stream's subject state, which the server resolves under the store
  lock. The run-active and run-index enumerations are unaffected and
  deliberately unchanged: their keys are created once and never
  replaced, and the run index additionally depends on creation-order
  replay that the new enumeration cannot provide.
- **A failed key fetch during those listings no longer silently shortens
  the result** (#698). Four of them treated any error as "skip this
  key", making a transient failure indistinguishable from a deleted
  one; only a genuinely missing key is skipped now.
- **`dagnats services list` and `dagnats trigger-type list` emit a
  stable order** (#698), including their JSON output, so results can be
  diffed across invocations. `dagnats trigger-type list` also no longer
  aborts when the bucket holds more than 10,000 keys; it warns and
  lists the first 10,000.

## [0.0.16] - 2026-09-14

### Breaking / behavior changes

- **The worker-group subject token is now sentinel-prefixed** (#704):
  `task.{task}.={group}.{runID}`, with the matching durable name
  `workers-{task}-={group}`. Previously `task.{task}.{group}.{runID}`
  could not be distinguished from a dotted task type, which is why a
  dotted task type could not carry a worker group at all and why a token
  granted the dotted prefix `a.b` could reach type `a` / group `b`
  (#695). Both mappings are now injective, so a dotted task type carries
  a worker group normally and `dag.ValidTaskGroupCombo` — an exported
  symbol — is **removed** along with the poll-time aliasing check it
  backed. Ungrouped subjects and durable names are unchanged.
  **Migration, required for any deployment using worker groups: upgrade
  the engine FIRST, then the workers.** Work-queue retention plus
  `DeliverAllPolicy` means grouped tasks published before an upgraded
  worker exists are held in the stream and delivered in full once it
  starts, so engine-first loses nothing. **Workers-first is unsupported**
  — the engine would still publish the legacy subject, and a grouped task
  published to a subject no consumer matches strands *indefinitely*
  rather than failing: `TASK_QUEUES` has no MaxAge, AckWait and
  MaxDeliver are inert with no consumer, and the per-step watchdog never
  arms because `step.started` never fires. The orchestrator logs any such
  stranded subject at startup, naming the message count and remediation.

## [0.0.15] - 2026-09-13

### Breaking / behavior changes

- **The default `max_store_bytes`** is no longer an unconditional 10 GiB.
  An unconfigured operator now gets `min(10 GiB, available disk at
  data_dir / 2)`, derived at config-resolution time (#687) — a small host
  (e.g. a 2 GB VM) no longer has its JetStream store budget silently set
  larger than the disk backing it. A budget over 80% of available disk
  (derived or explicit) is logged as a warning. If the disk backing
  `data_dir` has no space at all, startup now fails with a config-load
  error naming the data dir, instead of starting with an unusable budget.
- **A malformed (non-numeric) `DAGNATS_MAX_STORE_BYTES` env var** (previously
  silently ignored, leaving the 10 GiB default in place) **now aborts
  startup with a config-load error** naming the bad value. A well-formed
  but non-positive value (`0` or negative), from either the env var or the
  `max_store_bytes` `dagnats.yaml` key, already crashed startup before this
  change; it now fails the same way but with a clear, source-specific
  error message instead of a generic panic (#687).
- **Unrecognized `ci.yml` keys are now diagnosed instead of silently
  dropped** (#681) — in checks, the nested `retry:` block, `deploy:`,
  `defaults:`, and at the top level. A spec with a typo'd or unsupported
  key that previously validated clean now fails `/v1/ci/validate` with a
  positioned diagnostic. YAML merge keys (`<<:`) are respected, and
  top-level `x-`-prefixed keys are reserved extension/anchor space and
  left unscanned.
- **An exponential retry policy with no `multiplier` now backs off ×2 per
  attempt** (#683) — previously the unset multiplier computed
  `InitialDelay * 0^(n-1)`, so every retry after the first fired with zero
  delay. An explicit multiplier is now validated to `[1, 100]` at
  definition time.
- **A worker token granted a dotted task-type prefix no longer reaches the
  equivalent grouped queue** (#695). `task.{type}.{group}.{runID}` cannot
  distinguish a dotted task type from a task-plus-group, so a token holding
  `["a.b"]` could drain type `a` / group `b` — work it was refused when it
  asked by name. A poll is now authorized against every reading of the
  subject it derives, not the spelling the caller chose. **Migration:** a
  token scoped to an exact dotted prefix without also holding the ancestor
  (`["a"]`) can no longer poll that type ungrouped; scope to the ancestor.

### Added

- **`ci.yml` checks can declare retries** (#681): `retries: N` as
  shorthand (fixed strategy, 5s delay, mirroring the native format's
  legacy `Retries` defaults) or a full `retry:` block (`max_attempts`,
  `strategy`, `initial_delay`, `max_delay`, `multiplier`) mapped onto the
  step's retry policy. Previously both were accepted, validated, and
  silently discarded at compile.
- **Registered workflows can be deleted** (#682): `DELETE
  /workflows/{name}` and `dagnats workflow delete <name>`. Refuses with
  `409` while non-terminal runs exist (listing them) or while triggers
  still reference the workflow; `--force`/`?force=true` overrides. Both
  guards live in the service, so the CLI and HTTP surfaces share one
  contract. Deleting a definition removes its version keys but leaves run
  history readable.
- **Worker-group scoping, so a repository owner can supply their own
  runners** (#695). `POST /v1/tasks/poll` takes an optional `worker_group`
  and polls that group's consumer — previously a bridge-connected worker
  could only ever drain the ungrouped one, making `WorkerGroup` unreachable
  over HTTP. `POST /v1/tokens` takes an optional `worker_groups`, reported
  back on mint and in the listing; a group-scoped token cannot reach
  another group or the ungrouped queue. Absent means unscoped by group
  (existing tokens are unaffected); a present-but-empty list is refused at
  mint so it can never silently widen to "every group". Isolation is by
  subject: two groups derive non-overlapping consumer filters, so neither
  ever receives the other's messages.
- **`ci.yml` checks and `deploy` accept `worker_group:`** (#695), with a
  compile diagnostic when it is paired with a dotted compiled task type —
  including the `call:` path, which compiles to `dagger.call`. Without the
  diagnostic the failure was silent: a worker that idles forever against a
  subject nobody publishes to. Grouped steps need a single-token task type.

### Fixed

- **A live worker could intermittently vanish from `dagnats workers list`,
  the console, and trigger-owner liveness** (#699), roughly one listing in
  2000. `Directory.List()` enumerated via `kv.ListKeys()`, whose answer is
  built from a watcher's initial delivery and is not atomic with respect to
  concurrent writers; on the `history=1` workers bucket a heartbeat's `Put`
  landing inside the watcher's setup window dropped the key from the
  listing entirely, while `Get` still returned it. Enumeration now reads
  the stream's subject state, which the server resolves under the store
  lock, and costs one round trip instead of an ephemeral consumer per call.

### Changed

- **Lowering `max_store_bytes` below what an established store already
  reserves** no longer requires a manual per-stream trim before it takes
  effect (#688, following #685/#686). The embedded server now auto-trims
  stream ceilings over one restart: it temporarily admits the existing
  reservation, shrinks every stream's `MaxBytes` down to the configured
  budget's ceilings — discarding each stream's oldest messages as needed to
  comply, same as any other `MaxBytes` reduction — and the configured value
  takes full effect on the restart after that. If a stream outside dagnats's
  own set (operator-created, a mirror, an orphan) still holds the aggregate
  over budget once the managed streams have shrunk, startup fails with the
  same actionable message #686 introduced, naming the offenders, instead of
  silently re-entering recovery at an inflated limit on every future boot.

## [0.0.14] - 2026-08-29

### Breaking / behavior changes

- **`sidecar.InstallAll`** now takes the dagnats build version:
  `InstallAll(w io.Writer, dagnatsVersion string)`. Breaking for direct
  importers of the `sidecar` package (see Changed).
- **`worker.TaskContext`** gained `LogOut() io.Writer` / `LogErr() io.Writer`
  (#624/#652). Any out-of-repo type implementing `TaskContext` directly
  (not via `dagnatstest.MockTaskContext`, and not embedding a value this
  module constructs) stops compiling until it adds both methods.
- **`api.MountV1`** gained a third parameter, `tokenStore *workertoken.Store`
  (#627/#647).
- **`POST /workflows`** now fails with `400` on a def with an unsafe task
  type or `WorkerGroup`, or a dotted task type paired with a `WorkerGroup`
  (#674/#677) — previously it registered a run that could never dispatch.
- **An ungrouped worker no longer drains a grouped task type's work, and
  vice versa** (#674/#677). **Migration:** a deployment relying on an
  ungrouped worker to serve a task type that grouped workers also poll
  must add a matching grouped worker for that task type — see
  docs/wire-protocol.md "Task Subjects". A not-yet-upgraded durable for
  the same task type/group auto-upgrades in place the first time upgraded
  code claims it (logged once at `warn`, no maintenance window needed); a
  message already published under the old scheme to a subject with an
  extra token the new filter no longer matches is not redelivered to that
  durable and instead ages out via `MaxAge`.
- **`DAGNATS_BRIDGE_TOKEN`, when set, is the admin/root credential** for
  worker-token minting — the only credential `/v1/tokens` mint/list/revoke
  accept — and minting fails closed with `503` when it's unset (#627/#647).
  Bridge auth's existing dev-mode/env-token gate is otherwise unchanged.
- **`Orchestrator.Start()` now returns an error and fails startup** when the
  active-run index cannot converge, instead of silently starting with an
  incomplete reconciler view (#664/#668).
- **`GET /runs` and `POST /runs/cancel` are exact only over a newest-first
  scanned window**, not the full run population; both responses carry a
  `truncated` flag when the scan hit its bound before exhausting the index
  (#659/#663).

### Added

- **`GET /v1/workers` exposes the live worker directory (#628/#635).**
  Returns `{"workers": [...], "count": N}` (`workers` never `null`); wins
  Go 1.22+ mux precedence over the worker-runtime bridge's `/v1/` catch-all
  for this exact path.
- **`def_hash` on workflows + an annotation contract (#630/#636, #639).**
  `dag.DefHash` is a hex SHA-256 over a workflow def's canonical JSON,
  surfaced as `def_hash` on register/list; `protocol.Annotations` is the
  blessed (optional) shape a worker may put in `TaskResolution.Data` so a
  forge can pin failure/warning markers to a diff view — the engine never
  parses it. Docs correct an earlier claim that in-flight runs keep the def
  they started with; that guarantee ships separately, below.
- **Per-step `StartedAt`/`CompletedAt` timestamps (#626/#638).** Added to
  `dag.StepState`, stamped on the same snapshot writes the engine already
  makes (no extra KV writes); a UI can now render per-step durations or a
  waterfall from a run snapshot.
- **Run labels, label filters, bulk cancel by label (#629/#645).**
  `dag.WorkflowRun.Labels` (bounded: 16 labels max, key/value charset and
  length limits), settable on `POST /runs` and `POST /runs/bulk`, queryable
  via repeatable `?label=key=value` on `GET /runs`, and filterable on
  `POST /runs/cancel` — all composing with the existing `workflow`/`status`
  filters.
- **Terminal run events + a documented consumer contract (#625/#646).**
  Every terminal transition (including cancelled/compensated paths that
  previously published nothing) now publishes
  `event.run.{workflow}.{runID}.{status}` on `EVENTS` after the terminal
  snapshot durably persists, replacing the old `workflow.completed`/
  `workflow.failed` events that only 4 of 12 terminal paths triggered.
- **Mintable, revocable, scoped worker tokens (#627/#647).** New
  `internal/workertoken` KV-backed store: operators mint per-machine
  bearer tokens scoped to task-type prefixes (segment-aware matching)
  instead of handing out the admin secret; poll/resolve are enforced
  per-token, and revoked tokens are pruned once past a bounded count.
- **Queue-depth API + periodic snapshot events (#632/#649).** `GET
  /v1/queue` returns a per-task-type pending/oldest-wait snapshot sourced
  directly from `TASK_QUEUES`' unacked messages (no separate counter to
  drift); `event.queue.snapshot` on `EVENTS` publishes the same shape on
  change (plus a 60s heartbeat) so a consumer can watch depth live.
- **`ci/` package + `/v1/ci/{compile,validate}` (#633/#651).** Promotes the
  CI-spec compiler out of the nested `dagnats-ci` module's `internal/`
  tree into a public root package, and mounts two control-plane endpoints
  on top of it. Diagnostics now accumulate (bounded at 100) instead of
  failing fast on the first problem; `POST /workflows` itself stays
  spec-agnostic — the two `/v1/ci/*` routes are the only place `ci.yml`
  awareness enters the control plane.
- **Build-log hot lane, worker log writers, tail/follow API (#624/#652).**
  New `BUILD_LOGS` stream (`logs.{runID}.{stepID}.{attempt}`, TTL via
  `DAGNATS_BUILD_LOGS_TTL`); `TaskContext.LogOut()`/`LogErr()` for Go
  workers, `POST /v1/tasks/{id}/logs` for the bridge; `GET
  /runs/{id}/logs` for a paged read or SSE follow. Scope is deliberately
  the hot lane only — no S3 offload, no cold cache; retention past the
  TTL is a consumer's job, same posture as `history.{runID}`.
- **`run_terminal` trigger with loop guards (#634/#653).** Starts a target
  workflow when another workflow's run reaches a terminal state, sourced
  from the `event.run.*` contract above. Register-time self-trigger
  rejection, a `TriggerDepth`-bounded (8) refusal for cross-workflow
  cycles, and restart-safe dedup (the started run's ID is a deterministic
  hash of `{triggerID}|{sourceRunID}`, not a duplicate-window trick).
- **`ci.yml` checks may name a plain task type (#671/#673).** `Check.Call`/
  `DeployStep.Call` no longer force every check through `dagger.call`; a
  new `task:` field (mutually exclusive with `call:`) lets a repo whose
  workers already speak the plain worker protocol use `ci.yml` too.

### Fixed

- **`workflow validate` and `workflow register` silently skipped
  respond-reachability warnings (#613/#619).** `dag.ValidateRespondReachability`
  was already wired into the REST registration handler and the console's
  registration page, but neither CLI command an author actually runs
  offline called it — both reported clean success while missing/duplicate
  `respond` steps and missing schemas went unflagged. `workflow validate`
  now detects HTTP triggers offline (no NATS round-trip) from the parsed
  file's own `triggers` array; `workflow register` shares the same
  helper. `workflowValidateResult` gains `Warnings []dag.Warning`;
  `workflowRegisterResult` gains a distinct `RespondWarnings
  []dag.Warning` (kept separate from the existing missing-worker
  `Warnings []string` field rather than conflating the two shapes).
  Warnings print to stderr and never change exit code.
- **`dag.Validate` accepted task types that could never dispatch, and a
  dotted task type's consumer filter wildcard-matched unrelated sibling
  types (#674).** A step's `Task` was only checked for non-emptiness;
  `internal/engine`'s `StepSubject` builds `task.{Task}.{runID}` from it
  verbatim (no sanitization), so a `Task` with whitespace, a NATS
  wildcard, or a stray leading/trailing/empty dotted token registered
  cleanly and then silently never got dispatched. Separately,
  `internal/consumername.FilterFor` anchored on a trailing `>` wildcard,
  so a worker polling `build` also received `task.build.linux.<runID>` —
  a differently-typed task that only shared a dotted prefix. `dag.Validate`
  now enforces one charset/shape rule (`dag.ValidTaskType`, shared with
  `ci/compile.go`'s diagnostic and, for `WorkerGroup`, `dag.Validate`
  itself — `StepSubject` appends `WorkerGroup` as its own subject token,
  so an unsafe value is exactly as dangerous as an unsafe `Task`), and
  `FilterFor` anchors on exactly one trailing token instead of `>`. A
  workflow that pairs a dotted `Task` with a `WorkerGroup` is now also
  rejected: `FilterFor("render.gpu", "")` and `FilterFor("render",
  "gpu")` derive the byte-identical filter subject and durable name, so
  the combination could silently collide with an unrelated step. Dots
  remain legal in task types on their own (`dagger.call` still works) —
  isolation comes from the filter anchor, not from banning dots.
  A worker's `WithPartitions` (pcgroups elastic consumer) path built its
  filters inline and bypassed both the anchor fix and consumer-name
  sanitization; it now routes through the same `FilterFor`/`NameFor`
  helpers as the non-partitioned path.
  **Behavior changes:**
  - a workflow def with an unsafe task type or `WorkerGroup` (or a
    dotted task type paired with a `WorkerGroup`) now fails
    `POST /workflows` with 400 instead of registering a run that could
    never dispatch correctly;
  - an ungrouped worker no longer drains a grouped task type's work (or
    vice versa) — on `main` this was accidental overlap from the same
    `>` wildcard bug, not an intentional feature. **Migration:** any
    deployment that has been relying on an ungrouped worker to serve a
    task type other, grouped workers also poll must add a matching
    grouped worker for that task type — see docs/wire-protocol.md
    "Task Subjects".
  A durable a not-yet-upgraded worker or bridge process left behind
  (the old `>`-anchored filter, for the SAME task type/group) is
  auto-upgraded in place the first time the new code claims it — deleted
  and recreated with the new filter, logged once at `warn`. This is
  live, not a maintenance-window migration step. A durable whose filter
  differs for a genuinely different task type still collides loudly,
  unchanged. **Caveat:** any message already published under the old
  scheme to a subject with an extra token beyond what `*` now matches
  (e.g. `task.{type}.{extra}.{runID}` from a pre-upgrade dispatch the
  old `>` filter would have drained but the new one-token `*` does not)
  is no longer delivered to that durable — it sits on TASK_QUEUES until
  the stream's `MaxAge` retention expires it, rather than being picked
  up. This only affects messages published in the narrow window before
  a deployment's first upgraded process claims the durable; steady
  state is unaffected.
- **`dagnats sidecar install` could never fetch `dagnats-mcp-duckdb` (#621/#622).**
  The release workflow built the four tarballs but only uploaded them as
  workflow artifacts, expecting an operator to attach them by hand — which
  never happened, so no release from v0.0.1 through v0.0.13 shipped the
  asset and every prebuilt download 404'd. Compounding it, the download
  version was pinned to a hardcoded `0.0.1` that drifted 12 releases behind.
  The workflow now attaches the tarballs to the release on tag push, and the
  version is derived from the running dagnats build instead of a hand-bumped
  constant. Hosts with Go were unaffected (the install falls back to a local
  build); clean prebuilt hosts silently lost MCP DuckDB queries.
- **`worker_id` could be re-registered by a token that didn't own it
  (#650/#660, #667).** `POST /v1/workers/connect` wrote the registration
  under whatever `worker_id` the request body named, with no check tying
  the id to the caller's token — a second worker presenting a different
  token could overwrite the first's directory entry (hostname, task
  types, `token_id`). Not exploitable for task execution (poll/resolve
  were already token-scoped since #647), but it corrupted the `GET
  /v1/workers` directory. A connect from a different token now gets
  `409`; the admin bearer can still always take over. A follow-up
  (#667) found the ownership check mapped *any* KV revision conflict to
  that same `409`, including a same-owner race between a reconnect and
  the prior connection's own disconnect-time deregister, or its own
  heartbeat loop — those now retry against fresh state (bounded, 5
  attempts) before giving up, and persistent contention returns `503`
  with `Retry-After` instead of a wrongly-rejected `409`.
- **Admission-release recovery after finalize failures (#648/#661).** If
  the singleton-lock/concurrency-slot release step after a run's terminal
  snapshot save failed, the lock or slot leaked forever — three terminal
  paths (Failed, CompensateFailed, Compensated) had no debt recording at
  all, so the reconciler never even knew to look. `finalizeRun` now
  records the debt (`WorkflowRun.ReleasePending`) durably before
  publishing terminal events, and every terminal path routes through one
  shared `releaseAdmission` so the reconciler can recover it.
  `concurrency_runs` moved from a bare counter to a bounded member set
  keyed by run ID, so a replayed release can't double-decrement.
- **Runs could silently pick up a different workflow definition mid-flight
  (#637/#662).** `Orchestrator.loadRunAndDef` re-read the workflow def by
  name on every advance, so re-registering an existing name (e.g. a forge
  re-registering `ci/*.json` on every check-in) changed an in-flight run's
  steps, retries, concurrency, or timeouts on its very next advance. Runs
  now pin to the `def_hash` (#630) they started with via an immutable
  `name.v.<hash>` snapshot; a legacy run with no pinned hash keeps today's
  mutable-pointer behavior, and a missing version key for a pinned run
  self-heals when the mutable pointer's content hash still matches.
- **Filtered/paginated run scans could silently miss recent runs
  (#659/#663).** `GET /runs` and bulk cancel capped a lexicographically
  (NUID) ordered KV key scan *before* applying the filter, so once the
  run population exceeded the cap, a labeled or filtered query sampled an
  arbitrary subset — the exact runs a label filter exists to find were
  the likely casualties. A creation-ordered `runidx.<runID>` index now
  backs a single newest-first scan primitive shared by `GET /runs`, bulk
  cancel, and `ListRecent`; both responses report `truncated` when the
  scan hit its bound. A bounded repair sweep backfills the index for
  pre-existing runs.
- **The reconciler and quota scans could miss active runs beyond a capped
  window (#664/#668).** Recovery of runs owed an admission-release debt
  (see #648/#661 above) and the wedged-run sweep both depended on a
  bounded scan of the run population. A new `runactive.<runID>` marker —
  present iff the reconciler owns the run (non-terminal, or terminal with
  `ReleasePending`) — backs one `ListActive` listing per reconciler tick,
  independent of total run count; startup now fails loudly
  (`Orchestrator.Start()` returns an error) if the index can't converge
  rather than silently reconciling an incomplete view.
- **Every ordered JetStream consumer is now bounded via one helper; lint
  enforces it repo-wide (#675/#676).** nats.go v1.53.1's unbounded default
  `MaxResetAttempts` made an ordered consumer's `Next()` retry forever
  once its stream was deleted (first caught in `internal/api`'s build-log
  read/follow paths, #672). The bound now lives in one place,
  `internal/natsutil/ordered_consumer.go`, and seven more TELEMETRY/
  BUILD_LOGS ordered-consumer call sites (`internal/observe/spanread`,
  `cli/logs.go`, `cli/logs_search.go`, `cli/trace.go`, `cli/metrics.go`,
  `cli/clean.go`) route through it; CI now greps the whole tree to forbid
  a raw `jetstream.OrderedConsumerConfig{`/`OrderedConsumer(` call outside
  that file.

### Changed

- **`sidecar.InstallAll` now takes the dagnats build version**
  (`InstallAll(w io.Writer, dagnatsVersion string)`). It selects the matching
  `dagnats-mcp-duckdb` release asset; unversioned dev builds fall through to
  the existing build-from-source path. Breaking for direct importers of the
  `sidecar` package, which is not part of the published SDK reference.
- **OTel Collector bumped 0.102.0 → 0.159.0 (#620).** The pin was the
  file's birth value and had never been revisited, leaving it ~2 years
  behind upstream. Generated configs now use the `otlp_http` exporter name;
  0.159.0 still accepts the old `otlphttp` alias but warns per signal on
  every start.
- **CI hardening.** A `Docker` workflow builds the image and smoke-runs it
  on PRs touching the Dockerfile/Go sources (#657); a `race` job runs `go
  test -race` over the concurrency-heavy packages (`bridge`, `worker`,
  `internal/engine`, `internal/api`, `internal/workertoken`,
  `internal/natsutil`) that the fast `test` job doesn't cover (#669/#670);
  `.github/dependabot.yml` now watches all four Go modules, Actions, and
  the Dockerfile, grouped so the OTel/NATS release trains don't fragment
  into a dozen PRs a week, with a `binary-pins.yml` job covering the
  external `otelcol`/`dagnats-mcp-duckdb` pins Dependabot structurally
  can't see (#623), later corrected so OTel/NATS don't fall into the
  catch-all group (#655); and a round of flaky-test fixes (KV-purge
  cutoff determinism, a port-reservation TOCTOU, a log-follow test's
  wrong failure premise, a deleted-stream ordered-consumer hang) (#654,
  #665, #666, #672).
- **Dependency bumps.** OTel 1.44.0→1.46.0 / `otel/log`+`sdk/log`
  0.20.0→0.22.0 (with the resulting `attribute.KeyValue` migration in the
  NATS log exporter), `nats-server` 2.14.3→2.14.6, `nats.go`
  1.52.0→1.53.1, `orbit.go/pcgroups` 0.2.1→0.2.2 (#658);
  `mark3labs/mcp-go` 0.47.0→0.58.0 in `cmd/dagnats-mcp-duckdb` (#642); the
  Docker base images `golang:1.26-alpine`→`1.27-alpine` and
  `alpine:3.19`→`3.24` (#640, #641); `golang.org/x/net` and
  `google.golang.org/protobuf` (#656); GitHub Actions, grouped (#643).

## [0.0.13] - 2026-08-14

### Changed

- **OpenAPI 3.1 document types promoted to a public `openapi` package (#614).**
  `internal/openapi/types.go` moves to `openapi/` at module root (stdlib-only,
  zero dagnats-internal dependencies), matching the shape of `dag`,
  `dagnatsext`, and `dagnatstest`. Lets other modules import the document
  model without depending on this repo's `internal/` tree, which Go
  disallows. Synthesis logic (mapping workflows/triggers into the document
  model) stays in `internal/openapi`, now importing the public types. No
  behavior change — output is byte-for-byte identical.

### Documentation

- **Durable Endpoints made discoverable.** The HTTP-trigger + respond-step
  pairing (ADR-013 names it "Durable Endpoints") had solid dedicated docs
  but the name itself never appeared anywhere public-facing, the capability
  was missing from both the README's and docs site's top-level pitch, and
  onboarding pages had zero cross-links to it. Added the name to the
  existing README bullet, a docs-site Key Differentiators entry, a
  quickstart callout, and the page title.
- **Fixed duplicate page-title headings** on two docs-site pages (Service
  Discovery, Runtime-Generated Workflows) where a redundant body H1
  duplicated the theme-rendered frontmatter title.

## [0.0.12] - 2026-08-06

Bug-fix and cleanup release. Two real correctness bugs land: a silently-dropped
workflow trigger declaration (#607) and a shared JetStream drain loop that
could truncate DLQ listings and run event-history under load (#609). Rounds
out with the architecture-review nit sweep (#599) and removal of the unused
`actor/` package (#598).

### Fixed

- **`workflow register` no longer silently drops an unrecognized trigger
  declaration (#607).** A workflow-definition file that declared its trigger
  as a singular `trigger` object instead of the expected `triggers` array (or
  carried any other unrecognized top-level field) registered successfully
  with the trigger data thrown away — no error, no warning, no failed run.
  `workflow register` and `workflow validate` now reject unrecognized
  top-level fields with a clear error before any write. Also adds
  `workflow delete <name>` (`--force`/`--json`), which refuses to delete a
  workflow that still has triggers referencing it unless `--force` is passed.
- **`dlq list` and run event-history reads could silently truncate under load
  (#609).** The shared `fetchMessages` drain loop broke on the first
  inter-message delivery gap over 5ms, even with more messages still in the
  stream and the overall 10s deadline nowhere near — so `dlq list --all`
  could under-report entries while printing a misleading "truncated, use
  --all" footer. The drain now checks the consumer's pending count before
  giving up, so a brief delivery gap under load no longer ends the read
  early. Also fixes the DLQ confirm-modal's Retry/Discard buttons going
  silently dead on rows inserted by the live SSE feed after initial page
  load, by delegating the click listener instead of binding it once at load
  time.
- **Step-timeout retry test sized to the real worker dispatch floor (#591).**
  The worker dispatches task handlers serially per consumer, so a wedged
  attempt blocks the next redelivery for the full self-timeout window; the
  test's wait budget now reflects the real ~5.3s floor instead of an
  optimistic ~1s guess.

### Changed

- **Architecture-review nit sweep (#599).** `internal/engine/orchestrator.go`
  split into five per-event-kind handler files; the CLI's connect path
  replaced a panic/recover control-flow pattern with an error-returning
  `api.ResourcesReady` probe; the three root-level e2e test files migrated
  into `e2e/features/` under the shared topology-matrix harness; the
  one-consumer `testutil` package folded into its sole consumer; a stale
  precondition doc in `internal/natsutil/publish.go` corrected and backed by
  an assertion.
- **`dagnatstest` → `internal/api` coupling documented, not split (#601).**
  Investigated during the `testutil` fold above; no live consumer is
  currently blocked by the coupling, so ADR-023 records the decision to
  leave it as-is rather than take on speculative package-splitting work.

### Removed

- **Unused `actor/` package deleted (#598).** Zero non-test importers since
  its only consumer was removed in ADR-009; its own package doc had gone
  false (claimed NATS integration lived in `engine/`, which never imported
  it). Stale references swept from `docs/architecture/` and the docs site,
  including a full public page describing the runtime as still in use.
  ADR-009 gets a dated addendum recording the reversal.

## [0.0.11] - 2026-07-27

Refactor and reliability release. Splits three console god-files and the
`api.Service` control-plane facade into small, domain-focused units (#564–#569,
#576), and root-causes eight intermittent CI failures instead of papering over
them with longer timeouts — several turned out to be real bugs, not just
timing luck: a NATS KV `Keys()` scan racing an async multi-write snapshot
pipeline (#570), and a run marked `Failed` before its dead-letter entry
finishes publishing (#577).

### Changed

- **Console `DataSource` mega-interface split into ten domain ports (#564,
  #576).** The 41-method interface backing every console page test is now ten
  small ports (`RunStore`, `TriggerStore`, `DLQStore`, ...); the page-test fake
  is decomposed to match, so a test that only cares about one page no longer
  drags in the whole surface.
- **Console `pages.go` (2,150 LOC) split by domain (#567).** Workflow, run,
  DLQ-fragment, and search page builders move to their own files behind a
  single shared `pageWindow` pagination helper — the one piece of chrome
  genuinely common across list pages; everything else stayed with its domain
  builder rather than forcing a one-size-fits-all abstraction.
- **Console route registration replaced with a typed registry (#568).** ~50
  near-identical `mux.HandleFunc` closures become an ordered `[]consoleRoute`
  table, validated whole (empty pattern / nil handler / duplicate) before a
  single route installs — an invalid table can no longer partially mutate the
  mux.
- **`api.Service` (2,370 LOC) split by domain; run-list API collapsed (#566).**
  Four overlapping run-list entrypoints become two purpose-built ones
  (`ScanRuns` for bounded reads, `ListRuns` for an honest total/truncated
  envelope) instead of one API forcing every caller through the more
  expensive path.
- **`RunMutator` port extracted from the orchestrator (#565).** Approval and
  sleep step-kind handlers no longer take four separate load/save/complete/
  enqueue callbacks per call — they hold one cohesive port, shrinking
  `orchestrator.go` and the coupling surface for the next step kind.
- **`internal/engine` test suite (4,508 LOC in one file) reorganized by event
  kind (#569)**, alongside the handlers #565 extracted — lifecycle, spawn,
  map, sleep/wait, retry/recovery, and step-execution tests now live in
  focused files with zero scenario loss (verified by an exhaustive
  before/after function-body diff).
- **No-recursion rule now enforced repo-wide (#554, #560)** — `parseField`'s
  last recursive call site is gone, and a lint step keeps it that way.

### Added

- **Dispatch-time-resolved sleep flavors (#551)** — cron- and
  deadline-from-run-input-based sleeps are now resolved when the step
  dispatches, not when the workflow is defined.

### Fixed

- **Eight intermittent CI failures root-caused and fixed, not just
  retried-to-green (#562, #570, #573, #574, #577, #580, #584, #588).** Each
  was reproduced under induced contention with a real before/after failure
  count rather than assumed from a plausible-sounding timing story. Two
  turned out to be genuine bugs: `TestListRunsTruncation`'s undercount was a
  real race in the vendored `nats.go` KV `Keys()` ordered-consumer scan
  against an in-flight multi-write snapshot pipeline (#570); the bridge
  DLQ-population flake was a real ordering gap where a run's status flips to
  `Failed` and saves before its dead-letter entry finishes publishing (#577).
  The rest were timing budgets too tight for realistic `-p 4` parallel-test
  contention — a headless-Chrome print-smoke subprocess retry (#573), a
  topology-aware HTTP-respond timeout for the slower supercluster topology
  (#574), a widened worker-staleness test window (#584), and a relaxed
  cluster-setup sanity ceiling (#588) — each with a measured, justified
  margin rather than a round-number bump.
- **Discarded enrichment errors now logged, not silenced (#580)** — the
  workflows-list and runs-list page builders swallowed errors from
  secondary/enrichment DataSource calls; a real backend outage there is now
  observable instead of indistinguishable from "no data."
- **Trace context no longer silently dropped at four propagation gaps
  (#527, #530, #534, #538)** — inbound W3C trace context is now extracted in
  NATS micro handlers, trigger-service entrypoints, and carried through the
  bridge poll response into `protocol.TaskPayload`, so traces stay connected
  across those hops instead of restarting.
- **Bridge dispatch reliability** — `AckMap` entries now have a bounded
  lifetime so an abandoned dispatch cannot leak forever (#545, with its size
  gauge actually emitting per #549); bridge poll reuses durable task
  consumers instead of creating one per poll (#532), and span volume is now
  proportional to work done, not requests made (#531).
- **POSIX cron day-of-month/day-of-week semantics (#552)** — a schedule with
  both fields set now ORs them per POSIX cron, instead of requiring both to
  match.
- **Five previously-untested API handlers now covered, three made observable
  (#529).**
- **E2E test hardening**: worker-readiness waits are adaptive instead of
  fixed-short (#555); several fixed-duration sleeps replaced with real
  precondition polling (#558); a wall-clock race removed from the scheduler
  backfill test; JetStream store budgets derived from the server instead of
  guessed; trace-provenance assertions strengthened from absence-checking to
  presence-checking.

### Security

- **`google.golang.org/grpc`** v1.81.1 → v1.82.1, clearing a high-severity xDS
  RBAC / HTTP/2 advisory (transitive, via OpenTelemetry's OTLP exporters —
  dagnats does not use gRPC directly).

### Docs

- Documented that grouped task types are not pollable over the bridge (#546).

## [0.0.10] - 2026-07-17

Reliability release addressing **#523** — a bloated `workflow_runs` KV bucket
could stall *all* workflow execution, and there was no bounded way to recover
it. The orchestrator scans pending run snapshots on every completion, and the
reconciler scans the whole run set periodically; both used an all-or-nothing
batch read, so one slow key past the deadline turned into an engine-wide stall.

### Fixed

- **Reconciler survives a bloated run bucket (#523).** Pending-run scans are now
  bounded (cap 1000 keys) and *best-effort*: a slow or missing key is skipped,
  not fatal. A skipped or capped scan emits a `WARN` plus a
  `workflow.runs.scan_degraded` metric so the degradation is observable, and the
  engine keeps making progress while the bucket is oversized.

### Added

- **`clean --keep=N` / `--before-seq=N` bulk prune (#523).** An O(1) server-side
  stream-sequence purge to recover a bucket that has already cliffed past what
  the per-key `--older-than` loop can drain within the deadline. Both are
  force-gated (unless `--dry-run`), mutually exclusive with each other and with
  `--older-than`, and **skip work-queue streams** (`TASK_QUEUES`) so queued
  un-acked tasks are never silently discarded. `--dry-run` never prompts or
  mutates and reads backing-stream sizes so the estimate reflects tombstones the
  KV key count hides. These purge by *sequence, not age* — a blunt recovery
  tool; `--older-than` remains the safe default.

## [0.0.9] - 2026-07-17

Bug-fix release addressing **#521** — unbounded run storage and two
`dagnats clean` failures.

### Fixed

- **Bounded run retention by default (#521).** Terminal run snapshots in the
  `workflow_runs` KV now age out after 30 days by default (matching
  `WORKFLOW_HISTORY`), so run storage stays bounded without operator
  intervention. The pruner is terminal-only — in-flight runs are never touched,
  preserving snapshot-first recovery. Configure with `DAGNATS_RUNS_MAX_AGE`: a
  window (`720h`, `30d`, `2w`) or `0`/`off` to disable.
- **`clean` no longer errors on work-queue streams (#521).** `clean
  --older-than` now skips `TASK_QUEUES` (a work queue holds live pending work,
  not history) instead of failing with a pull-consumer ack-policy error
  (`10084`). A full `clean` still drains it.
- **`clean` no longer times out deleting run keys (#521).** Full bucket clears
  use an O(1) backing-stream purge; the `--older-than` path bounds each delete
  with its own timeout and stays cancellable.

### Changed

- **Run pruner is now on by default (30d).** An upgraded server begins deleting
  terminal runs older than 30 days, so they disappear from the console
  (consistent with the 30d history window). Set `DAGNATS_RUNS_MAX_AGE=off` to
  keep the previous keep-forever behavior.

## [0.0.8] - 2026-07-16

Hardens run-dispatch reliability, eliminates the CI test-harness flakes, and
brings the full dependency stack current — clearing all outstanding security
advisories.

### Fixed

- **WORKFLOW_HISTORY poison-loop backstop (#508):** the orchestrator history
  consumer now has a bounded `MaxDeliver` with a redelivery schedule and
  dead-letters exhausted handler-error events to `DEAD_LETTERS` instead of
  NAK-looping forever; a dead-letter-publish failure NAKs rather than silently
  dropping the event.
- **Fan-out span differentiation (#513):** map-instance (fan-out) enqueue spans
  now carry the real `workflow_name` without regranting control-plane
  capabilities — the capability-grant key and telemetry label are decoupled (the
  #380 deny-by-default invariant is preserved and regression-tested).
- **Cleaner shutdown:** `Orchestrator` / `Correlator` / `SleepTimer` `Stop()`
  now wait (bounded) for their JetStream consume loop to fully quiesce instead
  of only signaling it, closing a lifecycle race where a goroutine could still
  be mid-fetch after `Stop()` returned.
- **CI flakes fixed at the root** — both OS ephemeral-port / temp-dir races in
  shared test helpers: `StartTestCluster` cross-call port collision (#516) and
  `StartTestServer` `StoreDir` cleanup race (#520). No more rerun-to-green.

### Security

- **All 14 Dependabot alerts cleared** (7 critical / 2 high / 5 moderate):
  `golang.org/x/crypto` v0.49.0 → v0.54.0 (critical SSH auth-bypass /
  key-constraint / FIDO-U2F) and `golang.org/x/net` v0.52.0 → v0.57.0.

### Changed

- **OpenTelemetry** → v1.44.0 / v0.20.0 (coordinated across the tree).
- **NATS** server → v2.14.3, client (`nats.go`) → v1.52.0,
  `orbit.go/jetstreamext` → v0.3.1 — changelog-reviewed to confirm the JetStream
  consumer/advisory semantics this release depends on are unchanged.

## [0.0.7] - 2026-07-15

Closes the observability gaps blocking downstream freshness/trace tooling and
hardens run-dispatch durability. All six changes since v0.0.6.

### Added

- **Per-trigger `last_fired` / `next_fire` metrics (#501)** — the scheduler
  exposes `trigger_last_fired_seconds` and `trigger_next_fire_seconds` gauges so
  a consumer can detect a *missed* cron fire without hardcoding each schedule.
- **Differentiated task/enqueue span names + `workflow_name` (#503)** —
  enqueue/execute spans are named per task/type and carry the workflow name, so
  traces are no longer collapsed into one undifferentiated wall.
- **Trigger-fire spans + trace propagation (#504)** — cron fires start a
  `trigger.fire` span and propagate context to the engine, giving trigger
  identity and a proper trigger→engine parent hop.
- **Guaranteed W3C propagator in workers (#505)** — `NewWorker` installs a W3C
  TraceContext+Baggage propagator when none is configured, so incoming
  `traceparent` headers are no longer silently dropped.

### Fixed

- **Durable visibility for singleton-skipped runs (#502)** — a run skipped by
  singleton admission now persists a terminal record instead of silently
  vanishing (acked but never dispatched/findable); a snapshot-write failure NAKs
  for redelivery rather than dropping the run.
- **Deterministic supercluster test ports (#509)** — fixed a port-collision
  flake that surfaced as ~500s CI readiness timeouts.

## [0.0.6] - 2026-07-10

### Fixed

- **`worker.Stop()` now drains in-flight handlers before returning (#498 /
  #499)** — fixes the shutdown `sql: database is closed` race.

## [0.0.5] - 2026-06-25

A feature release — 14 PRs since `v0.0.4`. Two headlines: **runtime-generated
workflows** (agent runtimes, ADR-021 Phase A) — gated task handlers can author
and launch brand-new DAGs at runtime, bounded on every axis — and **nats-micro
service discovery** for the internal control plane. Also lands honest run
listing, opt-in run retention, and the `dagnats-ci` add-on scaffold.

### Added

Agent runtimes (ADR-021 Phase A) — runtime-generated workflows:

- **`ControlPlane` handle** on gated task handlers: `RegisterWorkflow` authors an ephemeral workflow def at runtime and `StartRun` launches a child run of it, so an LLM planner can compose known tools into a *novel* DAG and execute it durably — crash-recoverable like any other run. Opt-in and deny-by-default (#459, #376).
- **Generation-tree lineage**: every spawned run is namespaced under its root run (`agent.<root>.*`); a bounded, idempotent reaper GCs ephemeral defs after the root run is terminal, plus promotion wiring for durable (`promoted.*`) defs (#460, #377).
- **Per-runtime safety bounds**: per-tree quotas (max active runs, max ephemeral defs), a generation-depth cap (≤ the engine nesting ceiling), a register rate limit, and a `Budget()` method so a handler can self-throttle *before* hitting a quota (#461, #378).
- **Capability-grant security model**: deny-by-default `policy.control_plane.grant` / `promote` lists, a per-dispatch **nonce** binding each request to the run the worker is actually executing, promotion authorization, and an audit record for every grant decision and control-plane mutation (#462, #380).
- **Console → Agent runtimes** view: per-tree generation lineage, per-runtime budget consumption, and run **provenance** (a "runtime" tag on agent-spawned runs), live over SSE (#463, #379).

Service discovery (nats-micro):

- The internal control plane now runs as discoverable **`micro.Service`s** — `dagnats-api` (#456) and `dagnats-trigger` (#458) — answering the reserved `$SRV.PING` / `$SRV.INFO` / `$SRV.STATS` protocol, with a live **Console → Services** page sourced from `$SRV` discovery rather than a static registry (#457). All under the `#449` umbrella.

Other:

- **Run retention**: opt-in, drop-only retention sweeper (`runs_max_age` / `DAGNATS_RUNS_MAX_AGE`, disabled by default) (#455, #453).
- **`dagnats-ci` add-on module**: scaffold with a `ci.yml` compiler + webhook core, as its own nested Go module (#451).
- **Public `dagnatsext` worker seam** + per-step task metadata (#450).
- **Docs**: runtime-generated-workflows + service-discovery guides, README + configuration refresh, and ADR-021 Phase A implementation status (#464); auto-generated SDK reference docs refreshed with a CI drift guard that pins gomarkdoc's source-link ref so output is reproducible on CI's detached-HEAD checkout (#465).

### Changed

- The control-plane request/reply **subjects are unchanged** by the nats-micro adoption — every existing caller keeps working. The `micro.Service` wrapper only adds the discovery + per-endpoint statistics surface, and fan-out is preserved (no queue group, matching the prior plain-subscribe behavior) (#456, #457, #458).

### Fixed

- **CLI `run list` is now honest**: a globally time-ordered listing across all workflows, plus a run count and a `--since` filter, instead of the previous per-workflow truncated view (#454, #452).

## [0.0.4] - 2026-06-18

A bug-fix + console-completion release — 9 PRs since `v0.0.3`. Resolves two
firestorm production bugs (unbounded JetStream/heap growth; cron fire-record
"zombie" duration) and completes the engine-gated console telemetry/trace
surfaces (p50, Trace-ID/duration, waterfall).

### Added

Console / web UI:

- **Trace detail**: a span **waterfall** (per-span offset/width geometry from the existing span data) + a clickable **span-detail KV panel** (span/parent/workflow/step/task/run id + status), with a disclosure caret (#444).
- **Traces list**: real **Trace ID** + **Duration** columns (#443).
- **Triggers list**: inline **enable/disable toggle** (reusing the existing toggle route, read-only-gated) (#439).
- **Audit page**: **outcome filter** (success/denied/failed), a **denied-attempts callout**, and an **identity/auth-mode banner** (#439).

### Changed

- **Run completion is now honest across every terminal path.** `dag.WorkflowRun` gains `TraceParent` + `CompletedAt`; all 8 terminal transitions (complete/fail/cancel/loop-fail/map-fail/schema-fail/failed-start/compensated) funnel through a single `markTerminal` helper that stamps `CompletedAt` — no path can forget it (#443).
- **JetStream streams are now bounded.** History streams get `max_age` (WORKFLOW_HISTORY 30d, EVENTS 14d, DEAD_LETTERS 30d) + proportional `max_bytes` ceilings (a fraction of `JetStreamMaxStore`, so they scale from a 2 GiB host to 10 GiB+); `TASK_QUEUES`/`SLEEP_TIMERS` keep **no `max_age`** (they hold live/pending work) (#441, #446, #447).
- Embedded NATS server now sets `JetStreamMaxMemory` + a soft `GOMEMLIMIT` (`debug.SetMemoryLimit`) via a new `MaxMemoryBytes` config / `DAGNATS_MAX_MEMORY_BYTES` env, so the Go heap returns to the OS (#446).
- The snapshot-p50 tile is **neutral-colored** (snapshot-save isn't a run-latency SLO) (#442).
- The full test suite runs at bounded package parallelism (`-p 4`) so it's deterministic on high-core machines (#437).

### Fixed

- **JetStream store + heap grew unbounded under workqueue churn** (firestorm #441): the real cause was *unbounded history streams* (not the workqueue, which deletes on ack). Now bounded by `max_age` + proportional `max_bytes` + a memory limit. Verified recovery-safe (the orchestrator is snapshot-first; the `workflow_runs` KV is authoritative).
- **Cron fire-record duration ticked up forever** after a run completed / engine restart (firestorm #440): `enrichFireStatus` computed `time.Since(CreatedAt)`; now frozen at `CompletedAt − CreatedAt`.
- **Snapshot p50 never reached the console**: the metrics aggregator typed OTel `Temporality` as `int`, but the SDK serializes it as a string — so every histogram/sum record failed to decode and was silently dropped. Fixed the decoder (#442).

### Documentation

- Preserved the console design mockup (the deleted MagicPath source) in-repo under `docs/design/mockup/` so it's version-controlled and backed up (#438).

## [0.0.3] - 2026-06-16

A console (web UI) release — ~60 commits since `v0.0.2`, bringing the operator
console into fidelity with the design mockup and fixing two observability
correctness/resilience bugs.

### Added

Console / web UI:

- New pages: **Server** (NATS identity + JetStream account, live Varz/Jsz), **Connections** (`/connz`), **Consumers** (work-queue health), **Concurrency** (admission-control: slot pools, singleton locks, rate-limit + debounce gates), **Services** roster, **Traces** (cross-run + deep-linkable) with a per-run Trace tab, read-only **Worker detail** and **Function detail**, **KV** catalog + value inspector, **Config** self-portrait (access posture + engine invariants).
- **Dashboard** reshaped to the mockup: two-row layout (status tiles + telemetry sparkcards for throughput / p50 / error rate), recent-failures table, datatype sparklines, nav badges.
- **Workflow detail**: numbered step-DAG (type pills + `depends_on` edges) and a **Run workflow** action.
- **Logs**: dedicated Trace-ID column linking to traces.
- **Triggers** Add / Edit / Delete and per-run **Signal / Cancel** actions (existing API, read-only gated).
- Design foundation: teal / IoskeleyMono / borderless cards, Lucide SVG nav icons + collapse-to-icon rail, `dagnats://` wordmark, muted status palette matched to the mockup, IA grouped into Inventory / Activity / System.
- `dagnats demo seed --keep-alive`: rich demo mode for populating a console for review (#425).

### Changed

- **Metric export is now cumulative temporality** (was delta) with a 10s NATS reader interval, so the console's rate/sparkline/chart math (which assumes monotonic counters) renders correctly (#434).
- Real ldflags build-stamp surfaced in the console footer (#420).
- Nav IA reorganised; the Leases page and the Ops hub were removed/consolidated.

### Fixed

- **Metrics pump now uses an ephemeral consumer** — a durable consumer with an immutable start-time previously failed (`nats 10012`) on every engine restart and silently disabled all console metrics; restarts now keep the observability surface alive, and the legacy durable is cleaned up on upgrade (#435).
- Active-runs tile no longer shows a negative count (sourced from real run state) (#427); dashboard throughput no longer renders `-0.0`; the broken/garbled metrics throughput chart now draws correctly (#426, #429).
- Readable detail-page values (no longer near-black on dark) (#428); transparent table headers + consistent hover/focus/active states (#405); run-detail underline tabs (#423, #424).
- `observe`: `buildResource` honors `OTEL_RESOURCE_ATTRIBUTES` / `OTEL_SERVICE_NAME` via `resource.New` + `WithFromEnv()` (`cfg.Resource` still wins); `LogExporter` derives `service.name` from the record resource (#367, #368).
- `dag`: `sub_workflow` treated as a no-task step type (#371); `serve` fail-fast flag + loopback-preserving port fallback (#372); retired `/ui` stub redirects to `/console/` (301) (#366); HTTP-bridge workers propagate `AttemptNumber` so retry backoff + dead-lettering work (#384).

### Honesty discipline

- Mockup features lacking backing data were **omitted, not fabricated** (e.g. per-entity stat tiles, Services instance/version columns, snapshot-p50). Traces-list trace-id/service/duration and trace-detail waterfall geometry remain engine-gated and intentionally unbuilt.

## [0.0.2] - 2026-06-03

A large console (web UI) and engine release — ~77 commits since `v0.0.1`.

### Added

Console / web UI:

- Logs page with trace-ID search; Task Types registry page; Configuration self-portrait page.
- Workers / KV / Streams promoted to top-level navigation; collapse-to-icons rail with footer strip.
- Fire-now trigger button backed by a `FireTrigger` HTTP endpoint; inline Run button on workflow rows.
- Page-header partials with tile counters, empty-state partials, drill chevrons, build/identity footers.
- IBM Plex Sans/Mono typography (bundled OFL-1.1).
- NATS WebSocket listener for browser clients (live UI updates).

Engine / triggers / workers:

- `dagnats.yaml` configuration file with hot-reload.
- Trigger-type system: external trigger variant + schema validation, trigger-type versioning, `trigger_types` KV bucket + `TriggerTypeDef`, `RegisterTriggerType` / `WatchTriggers` SDK, `trigger-type list/describe` CLI, and `ExternalRegistrar`.
- Services registry: `services` KV + `RegisterService` SDK.
- `WorkerRegistration` enriched with identity + heartbeat fields.
- filewatcher external-trigger example.

### Changed

- Observability: raw publishes routed through `TracingPublisher`; handler-extractor wrapper.
- `TriggerRegistrar` interface + table-driven trigger dispatch.

### Fixed

- Numerous console fixes: dashboard tile rendering on empty metrics, run-detail SSE patches, connection-pill state, CSP fixture gating, print CSS, and empty-bucket workflow listing.

## [0.0.1] - 2026-05-03

Initial public release of `dagnats`, a workflow orchestration engine combining
DAG-based task graphs with NATS-backed coordination. Single-binary deployable
with embedded NATS server and webhook/cron triggers. Supersedes internal
pre-release tags `v0.1.0` and `v0.1.1`, which were never published.

### Added

- DAG-based workflow definition and validation engine.
- Embedded NATS JetStream server (no external broker required).
- Worker, server, CLI, sidecar, bridge, and SDK packages.
- Webhook and cron trigger sources with `backfill` semantics.
- Lazy orchestrator subsystem initialization (ADR-004).
- Apache-2.0 LICENSE.
- Auto-sync of landing-page version from the latest git tag.
- Step lifecycle events (`step.queued`, `step.started`, `step.completed`, `step.failed`) with deterministic ordering and an `AttemptNumber` semantic ([#137](https://github.com/danmestas/dagnats/issues/137)).
- Engine-side retry-backoff scheduler honouring per-policy delays ([#147](https://github.com/danmestas/dagnats/issues/147)).
- Step-level timeout watchdog with staleness checks ([#140](https://github.com/danmestas/dagnats/issues/140)).
- Per-task `WithAckWait` handler-registration option ([#144](https://github.com/danmestas/dagnats/issues/144)).
- Cross-process consumer name collision detection ([#145](https://github.com/danmestas/dagnats/issues/145), ADR-010).
- Worker durable consumers on `TASK_QUEUES` with orphan ephemeral migration ([#136](https://github.com/danmestas/dagnats/issues/136), ADR-006).
- Multi-stage `Dockerfile` and cross-platform release binaries via `make release`.

### Changed

- Engine is now the sole retry authority. Workers report failures via `step.failed`; the engine schedules backoff and dispatches the next attempt (ADR-011).
- Generic worker handler errors now publish `step.failed` (retriable) and Ack the message instead of NAKing with a hardcoded 5s delay ([#141](https://github.com/danmestas/dagnats/issues/141)).
- Removed the experimental `ActorOrchestrator` / `WorkflowActor` (ADR-009) — single orchestrator path going forward.

### Fixed

- Step state correctly transitions to `Running` when a worker pulls the task ([#137](https://github.com/danmestas/dagnats/issues/137)).
- Retriable `step.failed` now schedules a retry instead of leaving the run wedged at `attempts: 1/N` ([#147](https://github.com/danmestas/dagnats/issues/147)).
- Step `Timeout` now fires a watchdog instead of being a silent no-op ([#140](https://github.com/danmestas/dagnats/issues/140)).
- Fast-failing worker handlers no longer leave runs in `running, attempts: 0/N` ([#141](https://github.com/danmestas/dagnats/issues/141)).
- `Worker.Stop()` logs directory deregistration failures instead of swallowing them.
- Cron triggers with `backfill: false` no longer fire on registration ([#139](https://github.com/danmestas/dagnats/issues/139)).
- Workflow run input correctly forwards to root steps.

### Documentation

- ADR-006: durable task-queue consumers.
- ADR-009: remove experimental actor orchestrator.
- ADR-010: cross-process consumer name collision detection.
- ADR-011: engine as sole retry authority.

### Tests

- Regression guards for multi-task-type concurrency ([#138](https://github.com/danmestas/dagnats/issues/138)), `dagnats run start --json` ([#143](https://github.com/danmestas/dagnats/issues/143)), and `ListRunEvents` step-event inclusion ([#142](https://github.com/danmestas/dagnats/issues/142)).
- End-to-end test suites for retry-backoff, fail-fast, step-timeout, and `publishStarted` NAK-recovery paths.
