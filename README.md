<img src="docs/icon-192.png" alt="DagNats" width="72" height="72">

# DagNats

DAG-based workflow engine built on NATS for autonomous LLM coding pipelines.

Combines Hatchet-style DAG orchestration with Temporal-style durable execution, using NATS JetStream as the sole infrastructure dependency. Define workflows as directed acyclic graphs, register worker handlers, and let the engine handle task distribution, retries, event sourcing, and state recovery. Gated tasks can also **author and launch workflows at runtime** (agent runtimes), and the internal control plane is discoverable via nats-micro.

## Quick Start

### Install

```bash
# From source
go install github.com/danmestas/dagnats/cmd/dagnats@latest

# From a release tarball (linux/darwin, amd64/arm64)
# https://github.com/danmestas/dagnats/releases/latest
```

Or run the official Docker image:

```bash
docker build -t dagnats:latest .  # build locally; published image pending
docker run --rm -p 8080:8080 -e DAGNATS_HTTP_ADDR=0.0.0.0:8080 dagnats:latest
```

The HTTP listener binds to loopback by default, so inside a container it needs `DAGNATS_HTTP_ADDR` before the published port reaches it. On a non-loopback bind the console refuses requests until you set an auth mode (see [docs/console.md](docs/console.md)). The embedded NATS server also binds to loopback unless leaf remotes are configured, so workers must share the container's network namespace.

### Run

```bash
# One command — embedded NATS, engine, API, triggers
dagnats serve
```

Zero config. Embedded NATS with JetStream, event-sourced orchestrator, API server, and trigger system all running in one process.

Scaffold a new workflow project with `dagnats init my-workflow`, or browse `examples/` (try `cd examples/hello-world && go run .` after starting `dagnats serve`).

**Full walkthrough:** see [docs/getting-started.md](docs/getting-started.md) for a zero-to-running-workflow guide in eight steps.

### Defining workflows

Workflows are JSON files (the primary, registry-friendly format). The Go builder shown below is for programmatic construction — useful for tests and in-process scenarios.

```go
// Define a workflow with the Go builder
b := dag.NewWorkflow("code-review")
plan := b.Task("plan", "llm-planner").WithTimeout(5 * time.Minute)
code := b.Task("code", "llm-coder").After(plan).WithTimeout(10 * time.Minute)
test := b.Task("test", "test-runner").After(code).WithTimeout(10 * time.Minute)
review := b.Task("review", "llm-reviewer").After(test).WithTimeout(5 * time.Minute)
b.AgentLoop("fix", "llm-fixer").After(review).
    WithMaxIterations(10).WithTimeout(30 * time.Minute)
wf, err := b.Build()

// Register a worker (variadic options: worker.WithGroups, worker.WithPartitions)
w := worker.NewWorker(nc)
w.Handle("llm-coder", func(ctx worker.TaskContext) error {
    plan := ctx.Input()
    code := generateCode(plan)
    return ctx.Complete(code)
})
if err := w.Start(); err != nil {
	log.Fatal(err)
}
```

## How it works

Workflows are DAGs. The orchestrator subscribes to a NATS history stream and advances the DAG one event at a time, reading and writing run state to a KV bucket. Workers pull tasks from a durable JetStream consumer, execute handlers, and publish results back as events. Retries, step timeouts, and concurrency limits are scheduled by the engine through durable NATS primitives — no timer service, no external database, no Redis.

Agent runtimes allow granted task handlers to access a `ControlPlane` capability, register new workflow definitions at runtime, and spawn child workflows. Capability grants are deny-by-default and enforced via policy configuration. The internal control plane endpoints run as nats-micro services, making them discoverable and observable via standard NATS tooling (`nats micro ls`).

`dagnats serve` covers single-machine deployments. For leaf-node and distributed topologies, see the [Production guide](docs/production.md#deployment-topologies). Architecture decisions are recorded in [docs/architecture/](docs/architecture/) (ADR-006 onwards).

### Trigger kinds

Workflows can fire on five event sources:

- **Cron** — time-based; `dagnats trigger create <wf> --cron="..."`.
- **Webhook** — fire-and-forget at `POST /hooks/{path}`; answers 200 with the body `ok` and no run result.
- **NATS subject** — subscribe to a JetStream subject filter; one message → one run.
- **HTTP request/response** (**Durable Endpoints**) — synchronous endpoint at `/api/{path}` whose response comes from a `respond` step in the DAG. Use this when the workflow *is* an HTTP API. See [ADR-013](docs/architecture/adr-013-http-trigger-respond-step.md) and [`examples/http-respond/`](examples/http-respond/).
- **Run terminal** — starts a workflow when another workflow's run completes, fails, or is cancelled. Written to the `triggers` KV bucket; `trigger create` has no flag for it.

Cron, webhook, and subject triggers can be created with `dagnats trigger create`. Any trigger can also be declared inline in the `triggers` array of the workflow JSON, and `dagnats workflow register` creates it after registering the workflow.

## CLI

```bash
dagnats init <name>                                 # Scaffold new workflow project
dagnats serve                                       # Start embedded server
dagnats status                                      # Check system health
dagnats workflow list                               # List registered workflows
dagnats workflow register workflow.json             # Register a workflow
dagnats run start <workflow> [input] [--watch]       # Start a run (--watch tails events)
dagnats run status <run-id>                         # Check run status
dagnats run inspect <run-id>                        # Status + errors + DLQ in one view
dagnats run list [--workflow=X] [--state=running]   # List runs with filters
dagnats run events <id> [--full] [--type=T] [--step=S]  # View event history
dagnats run output <run-id>                         # Print final output of completed run
dagnats run cancel <run-id>                         # Cancel a running workflow
dagnats run signal <run-id> <name> <data>           # Send signal to a run
dagnats trigger create <wf> --cron="..."            # Create a trigger
dagnats trigger list                                # List triggers
dagnats trigger enable <id>                         # Enable a trigger
dagnats trigger disable <id>                        # Disable a trigger
dagnats trigger test <cron-expr> [--tz=TZ] [--count=N]  # Validate cron and show fire times
dagnats trigger delete <id>                         # Delete a trigger
dagnats dlq list [--run=<id>] [--limit=N]           # List dead-letter messages
dagnats dlq replay <seq>                            # Replay a failed message
dagnats dlq replay --run=<id>                       # Replay all failures for a run
```

All commands support `--json` for machine-readable output. Workflow JSON files support
editor autocomplete via `docs/workflow-schema.json` (add `"$schema"` reference).

## API

### REST

```
POST   /workflows              Register a workflow definition (201)
GET    /workflows              List all workflows
DELETE /workflows/{name}       Delete a workflow definition (404 if unregistered,
                               409 if non-terminal runs exist unless ?force=true)
POST   /runs                   Start a new run (201; a future run_at schedules it)
GET    /runs                   List runs
POST   /runs/bulk              Start many runs of a workflow
POST   /runs/cancel            Cancel runs in bulk
POST   /runs/retry             Retry failed runs in bulk
GET    /runs/{id}              Get run status
GET    /runs/{id}/logs         Get a run's task log lines
POST   /runs/{id}/cancel       Cancel a run
POST   /runs/{id}/signal/{name}  Send signal
POST   /runs/{id}/approval/{step}  Approve or reject an approval step
GET    /health                 NATS + JetStream connectivity check
GET    /health/cluster         Cluster membership and JetStream replica health
GET    /health/telemetry       Telemetry stream usage stats
GET    /ready                  Server readiness
GET    /openapi.json           OpenAPI spec (/docs renders it)
POST   /hooks/{path}           Webhook trigger endpoint (fire-and-forget, 200)
*      /api/{user-path}        HTTP trigger endpoints (synchronous; method + path
                               defined per workflow; response comes from the
                               workflow's respond step — see ADR-013)
```

Token management and worker-runtime routes live under `/v1/`.

## NATS Resources

Created by `natsutil.SetupAll(nc)` and `dagnats serve` (main ones; the full list is in the [NATS infrastructure](docs/site/content/docs/operations/nats-infrastructure.md) page):

| Type | Name | Purpose |
|------|------|---------|
| Stream | WORKFLOW_HISTORY | Immutable event log |
| Stream | TASK_QUEUES | Task distribution (work queue) |
| Stream | EVENTS | External triggers |
| Stream | DEAD_LETTERS | Permanent failures (30-day retention) |
| Stream | TELEMETRY | Observability signals (7-day retention) |
| Stream | SLEEP_TIMERS | Durable timers: sleeps, retries, step timeouts, scheduled runs |
| Stream | STICKY_TASKS | Worker-affinity task routing |
| Stream | TRIGGER_HISTORY | Trigger fire records |
| Stream | BUILD_LOGS | Task log lines |
| KV | workflow_defs | Workflow definitions |
| KV | workflow_runs | Run state snapshots |
| KV | triggers | Trigger definitions |
| KV | trigger_state | Cron timestamps |
| KV | signals | Cross-workflow signals |
| KV | checkpoints | Worker step state |
| KV | concurrency_runs | Per-workflow counters |
| KV | console_audit | Console audit log (operator + control-plane actions) |
| KV | http_idempotency | HTTP trigger idempotency-key → run_id and stored response payloads (1h TTL) |

## Testing

```bash
make test
# or directly:
go test ./... -timeout 600s
```

Tests use real embedded NATS servers (no mocks). Each test gets its own server via `natstest.StartServer(t)`. The full suite takes ~5 minutes locally (worker package ~75s, engine ~45s, e2e harness ~80s).

## Console

`dagnats serve` mounts a server-rendered operator UI at
`http://127.0.0.1:8080/console/` (loopback by default). The console
is a live window onto NATS state — workflows, runs, triggers,
dead-letter queue, audit log, and a metrics dashboard with anomaly
markers. Mutations (retry, discard, toggle) flow through the same
API the CLI uses, and SSE pushes row-level updates without polling.
For deployment, auth modes, env vars, and the production checklist
see [docs/console.md](docs/console.md).

## Documentation

| Guide | Description |
|-------|-------------|
| [Getting Started](docs/getting-started.md) | Workflows, workers, and first run |
| [Console](docs/console.md) | Operator UI: deployment, auth, env vars, key workflows |
| [Console Contributing](docs/console-contributing.md) | DX guide for changing the console |
| [Configuration](docs/configuration.md) | Config keys, env vars, file format |
| [Production](docs/production.md) | Deployment, security, tuning, observability |
| [Workflow Schema](docs/workflow-schema.md) | JSON schema reference |
| [AGENTS.md](AGENTS.md) | Conventions for coding agents (Codex, Cursor, Claude Code) |
| [Agent Runtimes](docs/site/content/docs/ai-patterns/runtime-generated-workflows.md) | Runtime-generated workflows and agent runtime patterns |
| [Service Discovery](docs/site/content/docs/operations/service-discovery.md) | nats-micro control plane endpoints |

For coding agents and LLM tools: a curated [`llms.txt`](https://dagnats-docs.daniel-mestas.workers.dev/llms.txt) (an index of every docs page) and a full-content [`llms-full.txt`](https://dagnats-docs.daniel-mestas.workers.dev/llms-full.txt) are generated from `docs/site/content` on every docs deploy (`make docs-gen-llms` for a local copy). Repo conventions for coding agents are in [AGENTS.md](AGENTS.md).

## Acknowledgements

dagnats's design draws on three bodies of work:

- **John Ousterhout** — *A Philosophy of Software Design.* Deep modules with small interfaces; information hiding; pulling complexity downward.
- **Dr. Richard Hipp** — the design discipline behind SQLite. Small, fast, reliable; zero-config where possible; minimal dependencies; long-term maintainability over feature breadth.
- **TigerBeetle's TigerStyle** — Safety > Performance > Developer Experience; assertions as contracts; bounded everything; zero technical debt.

We are grateful for the public writing and code these projects have shared.

## License

Apache License 2.0. See [LICENSE](LICENSE) for the full text.

The console bundles [IBM Plex](https://github.com/IBM/plex), Ioskeley Mono, and Datatype fonts under the SIL Open Font License v1.1; see the license files in [`internal/console/assets/fonts/`](internal/console/assets/fonts/) (`OFL.txt`, `OFL-IoskeleyMono.txt`, `OFL-Datatype.txt`).
