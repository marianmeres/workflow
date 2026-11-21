# @marianmeres/workflow

[![NPM version](https://img.shields.io/npm/v/@marianmeres/workflow.svg)](https://www.npmjs.com/package/@marianmeres/workflow)
[![License](https://img.shields.io/npm/l/@marianmeres/workflow)](LICENSE)

A durable workflow / orchestration framework for long-lived state machines. Built on PostgreSQL.

Instances persist across process restarts, sleep for days waiting for a signal or a timer, and resume from disk via [`@marianmeres/fsm`](https://www.npmjs.com/package/@marianmeres/fsm)'s `fromSnapshot`. Effects run as [`@marianmeres/steve`](https://www.npmjs.com/package/@marianmeres/steve) jobs (transactional outbox). The scheduler and inbox correlator are driven by [`@marianmeres/cron`](https://www.npmjs.com/package/@marianmeres/cron). Every statement runs through [`@marianmeres/sqlkit`](https://www.npmjs.com/package/@marianmeres/sqlkit), which also runs the schema migrations ([`@marianmeres/migrate`](https://www.npmjs.com/package/@marianmeres/migrate)).

**Ships no domain code.** Userland brings the definitions, handlers, and matchers. The framework provides the dispatch core and the durability story.

## Install

```sh
npm install @marianmeres/workflow pg
```

Node 24.20+ or 26.6+. The package does not depend on `pg`: install the one you build your pool with. `db` takes that `pg.Pool`, a connected `pg.Client`, or a sqlkit `Driver` — see [The database](#the-database-a-pool-a-client-or-a-driver).

Upgrading from 2.x? See [Upgrading to 3.0](#upgrading-to-30).

## Mental Model

A workflow is a **finite state machine with durable, long-lived instances**. Three concepts kept rigorously separate:

- **Definition** — Static, versioned, JSON-serializable graph of states. Pure data; handler/matcher ids are strings.
- **Instance** — One running occurrence of a definition. Lives as a row in `__workflow_instances`. Carries a _cursor_ (current node) and a separate _execution_state_ (lifecycle status).
- **Driver** — The advance engine. Stateless. Loads an instance, applies an outcome, dispatches the next step. Implemented as a steve job handler.

Each FSM state declares its **node kind** via `meta`:

| Kind         | When the driver sees this state                                                                   |
| ------------ | ------------------------------------------------------------------------------------------------- |
| `pure`       | Fire `ENTER` to route via guards. Inline-expand.                                                  |
| `effectful`  | Enqueue an effect handler job. Wait for completion.                                               |
| `suspending` | Park the instance (`waiting`). Wake on `wake_at` (`TIMEOUT`) or matched inbox signal (`MATCHED`). |
| `terminal`   | Mark instance `completed`.                                                                        |

The user's handler returns `{ outcome, data }`. The driver calls `fsm.transition(outcome, data)`. The transition table picks the next state. `data` is the transition payload only; a handler that wants a value kept for later nodes returns it in `context` — a shallow patch merged before the transition. There is no AI nondeterminism inside the FSM logic — return a label, look up the next node.

## Example

A supplier-replenishment workflow: detect low stock → send order email → wait up to 60s for a reply → classify with AI → write the order.

```typescript
import pg from "pg";
import { Jobs } from "@marianmeres/steve";
import { Cron } from "@marianmeres/cron";
import {
	createMigrate,
	Workflow,
	type WorkflowDefinition,
	WorkflowInboxCorrelator,
	WorkflowScheduler,
} from "@marianmeres/workflow";

// 1. Define the workflow (pure data — handler/matcher names are strings)
const stockReplenishment: WorkflowDefinition = {
	id: "stock_replenishment",
	version: "1.0.0",
	fsm: {
		initial: "detect_low_stock",
		states: {
			detect_low_stock: {
				meta: { kind: "effectful", handler: "checkInventory" },
				on: { LOW: "send_order", OK: "_end_ok" },
			},
			send_order: {
				meta: { kind: "effectful", handler: "sendOrderEmail" },
				on: { SENT: "await_reply", FAILED: "_end_failed" },
			},
			await_reply: {
				meta: { kind: "suspending", matcher: "matchEmailReply", timeoutSec: 60 },
				on: { MATCHED: "classify_reply", TIMEOUT: "_end_timeout" },
			},
			classify_reply: {
				meta: { kind: "effectful", handler: "aiClassifyReply" },
				on: {
					CONFIRMED: "write_order",
					DENIED: "_end_denied",
					UNKNOWN: "_end_unknown",
				},
			},
			write_order: {
				meta: { kind: "effectful", handler: "persistOrder" },
				on: { OK: "_end_ok" },
			},
			_end_ok: { meta: { kind: "terminal" }, on: {} },
			_end_failed: { meta: { kind: "terminal" }, on: {} },
			_end_timeout: { meta: { kind: "terminal" }, on: {} },
			_end_denied: { meta: { kind: "terminal" }, on: {} },
			_end_unknown: { meta: { kind: "terminal" }, on: {} },
		},
	},
};

// 2. Connect + migrate. Everything below takes this one pool: sharing it is
// what puts a job insert in the same transaction as the instance write.
const pool = new pg.Pool({/* ... */});
await createMigrate(pool).up("latest");

// 3. Construct the runtime: steve.Jobs + cron.Cron are owned by *you*. The
// workflow framework attaches its handlers to them and the consumer owns
// the start/stop lifecycle. Share them with your app's other job/cron work
// if you want — they coexist by type/name on the same underlying tables.
//
// `autoCleanup` is not optional in practice: it runs steve's reaper, which
// is the only thing that notices a job whose worker died mid-run. Without
// it such a job sits in `running` forever and its instance never moves
// again. See "Persistence Guarantees" below.
const jobs = new Jobs({ db: pool, autoCleanup: true });
const cron = new Cron({ db: pool });

// 4. Construct the Workflow. It registers `workflow.advance` + one
// `workflow.effect.<name>` handler per registered handler on the injected
// Jobs (via `jobs.setHandler`).
const wf = new Workflow({
	db: pool,
	jobs,
	tenantId: "default",
	definitions: [stockReplenishment],
	handlers: {
		checkInventory: async (args) => ({ outcome: "LOW", data: { stock: 3 } }),
		sendOrderEmail: async (args) => ({ outcome: "SENT", data: { messageId: "..." } }),
		aiClassifyReply: async (args) => ({ outcome: "CONFIRMED", data: {} }),
		persistOrder: async (args) => ({ outcome: "OK", data: { orderId: "..." } }),
	},
	matchers: {
		matchEmailReply: ({ signal }) => signal.source === "email",
	},
});

// 5. Attach the scheduler + correlator ticks to the injected Cron.
const scheduler = new WorkflowScheduler({ cron, workflow: wf });
const correlator = new WorkflowInboxCorrelator({ cron, workflow: wf });
await scheduler.register();
await correlator.register();

// 6. Start the runtimes. The consumer owns these.
await jobs.start(4);
await cron.start(2);

// 7. Create an instance
const instance = await wf.create({
	definitionId: "stock_replenishment",
	definitionVersion: "1.0.0",
	correlationToken: crypto.randomUUID(),
});

// 8. When an external signal arrives, append it to the inbox. The
// correlator's next tick matches it to the waiting instance and fires
// `MATCHED` on the FSM.
await wf.appendInbox({
	source: "email",
	correlationToken: instance.correlation_token!,
	payload: { subject: "Re: order", body: "yes please" },
});

// 9. Graceful shutdown — stop what you started.
await cron.stop();
await jobs.stop();
```

There is a clickable version of all of this in [`example/`](./example): the same wiring,
a graph you can watch an instance walk, and a button for each way it can go wrong. See
[The interactive example](#the-interactive-example).

## How It Works

```
┌─ User application ─────────────────────────────────────────────────┐
│  WorkflowDefinition (pure data) + Handlers + Matchers              │
│  steve.Jobs + cron.Cron (consumer-owned; start/stop)               │
└────────────────────────────┬───────────────────────────────────────┘
                             ▼
┌─ @marianmeres/workflow ────────────────────────────────────────────┐
│  Workflow              WorkflowScheduler    WorkflowInboxCorrelator │
│    │ attaches to        │ attaches tick to   │ attaches tick to     │
│    │ injected Jobs       │ injected Cron      │ injected Cron        │
│    ▼                     ▼                    ▼                     │
│  __workflow_instances · __workflow_inbox · __workflow_history       │
└────────────────────────────┬───────────────────────────────────────┘
                             ▼
                          PostgreSQL
```

The framework owns no runtime processes. It registers job and cron handlers on the `Jobs` and `Cron` instances you pass in; you call `start()` / `stop()` on them. This lets the workflow's jobs/crons coexist with your application's own — they share `__job` / `__cron` tables and coexist by `type` / `name`. Sharing one runtime per process is cheaper than running parallel pollers — and safer: a `Jobs` or `Cron` that polls these tables without the workflow handlers attached silently noops the work it claims (see [Failure Modes](#failure-modes)).

A single steve job type — **`workflow.advance`** — encapsulates one step of the driver. Its payload is `{ tenant_id, instance_id, kind, expected_seq, outcome?, outcome_data?, inbox_id? }`. The handler:

1. Locks the instance row inside a transaction.
2. Drops the job if the instance is already terminal, if `expected_seq` no longer matches the row's `seq` (the fence — see below), or if the row is not in the state this `kind` of advance expects.
3. If an `outcome` was supplied (wake from effect / signal / timer), applies it via `fsm.transition(outcome, data)`. If the FSM rejects, the instance is marked `failed`.
4. Loops on the current state's `meta.kind`, settling at the first terminal / effectful / suspending state and persisting the new cursor + execution_state — and bumping `seq` — in the same transaction.
5. For effectful nodes, enqueues a **`workflow.effect.<handlerName>`** steve job carrying that new `seq`. On its success, the effect handler enqueues a fresh advance carrying the outcome. On terminal failure, the instance is marked `failed`.

**The advance is the only writer of instance rows** (bar the job-failure hooks and the `cancel` / `retry` admin calls, which settle a row directly and bump `seq` with it). Everything else — the scheduler, the correlator — only _pokes_: it reads what looks due and enqueues an advance for it. A poke that is lost to a crash costs nothing, because whatever made the row look due is still true next tick; a poke that arrives twice costs nothing, because the second one is fenced out.

The **fence** is the `seq` column. Every settle-point write bumps it, and every advance/effect job carries the value it was issued against. A job whose value no longer matches belongs to a step the instance has already left — a duplicate, or a zombie from a worker that hung — and is dropped with a debug log rather than applied to a row that moved on.

The **scheduler** runs as a registered cron job (default `* * * * *`). Each tick is read-only: it selects `waiting` rows whose `wake_at` has passed and pokes one `TIMEOUT` advance per row (the advance re-checks due-ness under the lock and clears `wake_at`). A second scan pokes instances stuck in `pending` for longer than `stalePendingSec` — rows whose `start` advance was lost (see [Persistence Guarantees](#persistence-guarantees--idempotency)).

The **correlator** runs as a registered cron job (default `* * * * *`). Each tick claims a batch of unprocessed `__workflow_inbox` rows, finds the live instance owning the `correlation_token`, runs the user's `matcher` for the current state, and pokes a `MATCHED` advance carrying the _inbox row id_. The advance re-reads that row under a lock and marks it processed in the same transaction as the transition, so a signal is never consumed without being delivered.

## Versioning Definitions

Each instance row stores `definition_version`. The framework looks up the definition by exact `(id, version)` match — **pin-and-freeze**. Bump the version for any change to the graph, payload schema, or handler semantics. Keep old versions registered until the last instance using them drains. Git remembers; the DB stores only a pointer.

## Persistence Guarantees & Idempotency

- **The instance write is one PG transaction.** Cursor, execution_state, wake_at, `seq` and history are written together, and a signal delivery marks its inbox row processed in that same transaction.
- **The follow-up job is in that transaction too, when the queue shares the database handle.** Give `Jobs` the same pool, client or driver as the `Workflow` and a job enqueued inside a transaction is part of it: `create()` writes the instance and its first advance together, and an advance writes the row and the effect job it dispatches together, or neither. That is the transactional outbox. A `Jobs` built on a connection of its own still works, as it did before 3.0: its inserts stand alone, so a job can be claimed before the transaction that enqueued it has committed, or exist for one that rolled back. The fence covers both.
- **Job delivery is at-least-once either way, and fenced.** Steve retries a failed attempt, an expired job is re-queued, every tick re-pokes what still looks due. A duplicate advance or effect job is recognized by `seq` and dropped. The fence is what makes the extra deliveries harmless, not their absence. `seq` arrives with schema 1.2.0 — run `createMigrate(pool).up("latest")` when upgrading.
- **Handlers must be idempotent.** The fence protects the _instance row_, not the outside world. A handler can still run twice — a worker that completed the side effect and then died before steve recorded the attempt gets retried. Use upserts, idempotency keys, or check the existing state.
- **Run `Jobs` with `autoCleanup: true`** (or call `jobs.cleanup()` periodically). Steve's reaper is the only thing that marks a job whose worker died as `expired`; without it that job stays `running` forever and its instance never moves again. With it, the framework re-queues the identical payload up to `redispatchLimit` times before giving up and failing the instance — the fence makes the re-queue a no-op if the dead worker's transaction did commit.
- **A `pending` instance is re-poked** after `stalePendingSec` (default 300s). That covers a `start` advance that was lost: `retry()` enqueues after its commit, so a crash in between leaves the row with no job, and a job claimed by a `Jobs` that has no handler for it is consumed without effect.

## Signals: early, late, deferred

`appendInbox` never blocks on the instance being ready for the signal. What the correlator does with a row depends on what it finds behind the token:

| Situation                                                                            | What happens                                                                                        |
| ------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------- |
| Instance is `waiting` at a node that accepts `MATCHED`, matcher says yes             | Advance poked; `signal_received` + the transition commit with the row's `processed_at`              |
| Matcher says no                                                                      | `signal_rejected` history; row marked processed                                                     |
| Matcher throws                                                                       | Row deferred — re-examined next tick, with an error log                                             |
| Instance is live but not `waiting` yet (still running the step that emits the token) | Row deferred                                                                                        |
| Instance is `waiting` at a node with no `MATCHED` edge (e.g. a timer-only delay)     | Row deferred                                                                                        |
| No live instance owns the token, or the one that did has failed                      | Row marked processed with a warn log (plus `signal_rejected` history if a terminal instance exists) |

"Deferred" means the row stays unprocessed and is looked at again on the next tick — an early signal is early, not wrong. Only one signal per instance is poked per tick; the rest defer, because a second one would be fenced out anyway.

Two consequences worth knowing: a deferred row is retried indefinitely (a permanently-throwing matcher logs on every tick), and rows are claimed `ORDER BY received_at LIMIT tickBatchSize`, so a deferred backlog larger than the batch would shadow newer rows.

## Failure Modes

| Failure                                                                             | Behavior                                                                                                                                                                                                                                                                                                                                 |
| ----------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Effect handler throws repeatedly                                                    | Steve retries the job `effectMaxAttempts` times, then the instance is marked `failed`; `effect_failed` history entry.                                                                                                                                                                                                                    |
| Advance job throws repeatedly                                                       | Steve retries the job `advanceMaxAttempts` times (default 10, ~17min of backoff), then the instance is marked `failed` with the last attempt's error message.                                                                                                                                                                            |
| Worker dies mid-job                                                                 | Steve's reaper (needs `autoCleanup`) marks the job `expired` — steve never retries those. The framework re-queues the identical payload, up to `redispatchLimit` dispatches in total, then fails the instance.                                                                                                                           |
| Lost advance: the side effect happened but the follow-up advance was never enqueued | The effect job is retried (if the enqueue threw) or re-dispatched after expiry (if the process died). Either way the handler runs again — the instance never left that `seq`, so the fence lets it through — and the advance is enqueued. **This is why handlers must be idempotent.**                                                   |
| FSM rejects the outcome label                                                       | Instance marked `failed`; `transition_rejected` history entry.                                                                                                                                                                                                                                                                           |
| Pure node with no guard matching                                                    | Instance marked `failed`; `transition_rejected` history entry.                                                                                                                                                                                                                                                                           |
| Definition missing on advance                                                       | Instance marked `failed`. Keep old versions registered until drained.                                                                                                                                                                                                                                                                    |
| A `failed` instance you want back                                                   | `wf.retry(id)` puts it back to `pending` at its current cursor and re-runs that node — no new instance, no replay of the effects it already did. `wf.retry(id, { force: true })` covers a `running` one whose worker died. Nothing is fixed by retrying alone: fix the cause first.                                                      |
| An instance that should not finish at all                                           | `wf.cancel(id, reason?)` marks it `cancelled` (terminal) and drops its timer and its correlation token. Jobs already in flight for it are fenced out — a queued effect job skips its handler rather than firing the side effect.                                                                                                         |
| A second `Jobs` or `Cron` in a process that never registered the workflow handlers  | **Silent data loss.** Both libraries fall back to a noop for an unknown `type` / `name`: steve marks the job completed, cron marks the tick run and advances `next_run_at`. Share one runtime per process, or make sure every process that starts a `Jobs`/`Cron` on these tables also constructs the `Workflow` and calls `register()`. |

## Observability

Every transition, dispatch, signal, and failure is appended to `__workflow_history`. Read it via:

```typescript
import { getHistory } from "@marianmeres/workflow";
const events = await getHistory(pool, instanceId);
```

## Multi-tenancy

Pass `tenantId` to `Workflow`, `WorkflowScheduler`, and `WorkflowInboxCorrelator`. All three tables (and Cron's internal tables) carry `tenant_id`, so instances, inbox rows, history, and the tick registrations are scoped: a `Workflow` only ever sees its own tenant's rows.

**The queues are not scoped, though.** Both steve and cron claim the next due row globally — no tenant filter, no type filter — and both fall back to a noop for work they have no handler for. So running one process per tenant against a shared database does _not_ isolate them: process A will claim process B's jobs and cron ticks, and silently noop the ones whose handler it does not have. That is safe only when every such process registers the _same_ definitions, handlers, and ticks (which makes the per-process scoping pointless anyway).

The supported shape today is one runtime per database, serving whichever tenants it has definitions for. Tenant scoping is for keeping data apart, not for partitioning workers.

## The database: a pool, a client or a driver

`db` — on `Workflow`, `createMigrate()` and `getHistory()` — takes one of three things:

- a node-postgres `pg.Pool`, the recommendation;
- a connected `pg.Client`: one session, so every statement and every transaction takes its turn on it;
- a [sqlkit](https://www.npmjs.com/package/@marianmeres/sqlkit) `Driver` of the `pg` dialect.

Anything else is a `TypeError` at construction. The package never closes what it is given.

```typescript
import { createPgDriver } from "@marianmeres/sqlkit/pg";

const db = createPgDriver(new pg.Pool({ connectionString: process.env.DATABASE_URL }));
await createMigrate(db).up("latest");

const jobs = new Jobs({ db, autoCleanup: true });
const cron = new Cron({ db });
const wf = new Workflow({ db, jobs, definitions, handlers });
```

A pool or a client is turned into sqlkit's driver for it (`toPgDriver`), and sqlkit keeps one driver per pool and per client. So handing the same pool to `Jobs`, `Cron` and `Workflow` gives all three the same driver, exactly as building it yourself does (which needs `@marianmeres/sqlkit` among your own dependencies). What that means:

- **It carries transactions in the calling context.** A statement issued inside a `db.transaction()` callback is part of that transaction, whichever library issues it. That is how a steve job enqueued by an advance commits with the instance row.
- **Your own transactions count too.** `wf.create()`, `wf.appendInbox()`, `wf.cancel()` and `wf.retry()` called inside your `db.transaction()` are part of it: the instance exists only if you commit. Create an order and the workflow that fulfils it in one transaction.
- **A matcher runs inside the correlator tick's transaction.** What it reads through the shared driver, it reads there. Each matcher call is wrapped in a savepoint, so a statement of its own that fails defers that one signal and leaves the rest of the tick intact.
- **Make steve's first call of a process outside any transaction.** Steve checks its schema once per `Jobs` instance, on first use; inside a transaction that then rolls back, on a database with no steve tables yet, the schema is rolled back with it and is not checked again. `jobs.start()` is such a call. A producer-only process never starts its queue, so its first steve call would be the one inside `wf.create()`'s transaction: give it one before that, such as `await jobs.healthPreview()` at boot.
- **`dbRetry` on the `Jobs` cannot help inside a transaction**: after a failed statement Postgres has aborted it. The advance fails as a whole and steve retries the job.
- **One copy of sqlkit.** The one-driver-per-pool rule holds among callers of the same copy of the package. If your dependency tree ends up with two (a version of steve or cron on another sqlkit minor), build the driver once and pass that, as above.

A `Jobs` on a different pool is a different driver: none of the above applies to it, and its inserts are statements of their own. See [Persistence Guarantees](#persistence-guarantees--idempotency).

## Upgrading to 3.0

3.0 runs every statement through [`@marianmeres/sqlkit`](https://www.npmjs.com/package/@marianmeres/sqlkit) and moves to `@marianmeres/steve` 4 and `@marianmeres/cron` 4, which do the same. The database schema is unchanged: there is no migration to run. Code that hands one `pg.Pool` to `Jobs`, `Cron` and `Workflow` and calls the documented methods compiles as it is.

### Changed

- **Requires `@marianmeres/steve` 4 and `@marianmeres/cron` 4**, and Node 24.20+ or 26.6+ (sqlkit's floor). Both are source-compatible with their 3.x; their own upgrade notes cover what changes underneath.
- **A job enqueued inside a transaction is part of it**, when the `Jobs` was given the same pool, client or driver as the `Workflow` — which the documented wiring always did. In 2.x steve inserted on a connection of its own, so the job stood apart from the instance write. Nothing to change; two windows the fence used to cover no longer open (a job claimed before its transaction committed, a job left behind by one that rolled back). See [The database](#the-database-a-pool-a-client-or-a-driver).
- **`Workflow.db` is a sqlkit `Driver`**, not the `pg.Pool` you passed. Code that called `wf.db.connect()` or `wf.db.end()` keeps its own reference to the pool instead; `wf.db.query(text, params)` still works.
- **`enqueueAdvance(payload)` and `enqueueEffect(handler, payload)` lost their first argument**, a database handle that was never used. They are internal, but public: a stub of `JobEnqueuer` in your tests drops the parameter.
- **Database errors are sqlkit's.** A failed statement rejects with a `SqlError` (`ConnectionError`, `DeadlockError`, `UniqueViolationError`, …). `code` and `message` are node-postgres's; the original error is `cause`.
- **An invalid `db` throws at construction**, a `TypeError` from `new Workflow()` or `createMigrate()`, not at the first query.
- **Statements run on a checked-out connection** (`pool.connect()`), never through `pool.query()`. A wrapper around `pool.query` that logs or measures does not see them.
- **The pool's `error` event has a listener.** sqlkit's driver listens to its pool (or client), so an idle connection the server dropped is a process warning; with no listener of your own it used to end the process.
- **`createMigrate()` returns a `@marianmeres/migrate` 2 instance** over sqlkit's migrate wiring: a run holds an advisory lock, so replicas booting together wait for each other, and each version is a transaction of its own, committed with its version mark. `up("latest")` and `down(version)` are called as before. An existing `__workflow_migrations` table is read and continued as it is.
- **The package no longer depends on `pg`.** It never imported it at runtime. Install the `pg` you build your pool with, as you already do.
- **No new versions on JSR.** 2.2.0 is the last one there: sqlkit, steve 4 and cron 4 are published to npm only.

### New

- **`db` accepts a connected `pg.Client` or a sqlkit `Driver`** beside a pool, on `Workflow`, `createMigrate()` and `getHistory()`.
- **Workflow calls join your transaction** when you share the driver: an instance, or an inbox signal, written together with your own rows.
- **A matcher's failed statement no longer costs more than its own signal**: each matcher call runs in a savepoint of the tick's transaction.

## Breaking changes in 2.0

- **`project_id` renamed to `tenant_id` throughout**, aligning with the
  ecosystem's tenant-scoping convention (`@marianmeres/cron`,
  `@marianmeres/steve`). This covers the DB column on all three tables, the
  `tenant_id` field on `WorkflowInstanceRow` / `InboxRow` / `HistoryRow`, the
  `tenantId` option on `Workflow` / `WorkflowScheduler` /
  `WorkflowInboxCorrelator`, the `tenantId` key in `HandlerArgs` / `MatcherArgs`,
  the `tenant_id` key in `AdvanceJobPayload` / `EffectJobPayload`, and the
  `DEFAULT_TENANT_ID` export (was `DEFAULT_PROJECT_ID`).

  Run `createMigrate(pool).up("latest")` once on upgrade. Schema version 1.1.0
  renames the column in place on all three tables, preserving existing data. It
  is idempotent, and `down("1.0.0")` reverses it.

  Jobs enqueued by 1.0.x carry the old `project_id` key in their steve payload.
  The driver reads either key, so anything already queued at upgrade time drains
  normally. That fallback is a transitional shim and will be removed in a later
  major.

- **Requires `@marianmeres/cron` 3.x**, which performed the same rename on its
  own tables. If you are upgrading an existing database, run its migration once
  too — the cron tick registrations otherwise fail against the legacy column:

  ```typescript
  import { Cron } from "@marianmeres/cron";
  await Cron.migrate(pool);
  ```

  Fresh installs need no action. `@marianmeres/steve` 3.x self-heals its own
  schema on init, so it needs nothing either.

## The interactive example

A control panel for one workflow instance: create it, approve it, reject it, let its timer
run out, hand it a signal its matcher declines, break the effect that books it, cancel it,
retry it — and watch the graph, the history and the inbox as each of those lands.

```sh
pnpm install
createdb example_workflow    # or point EXAMPLE_PG_* at a database you already have
pnpm run example             # → http://127.0.0.1:21340
```

The highlighted node is the cursor; the badge on it is the execution state. The countdown
is `wake_at`. The tick panel switches the scheduler and correlator to manual, so you can
watch the poke model one press at a time — and since every field on the page was read back
out of PostgreSQL, stopping the server mid-wait and starting it again changes nothing.

See [`example/`](./example) — the workflow itself (definition, handlers, matcher) is
[`example/workflow.ts`](./example/workflow.ts), which is the shortest complete answer to
"what does userland actually write?".

## API

See [API.md](API.md) for the full reference. See [AGENTS.md](AGENTS.md) for the agent-oriented guide.

## Development

Node LTS (`.node-version`), pnpm, Biome, `node:test`. The source is erasable-only
TypeScript that Node runs directly; `dist/` is built only for publishing to npm. The
tests need a PostgreSQL database: copy
`.env.example` to `.env` and set the `TEST_PG_*` credentials (without them every
database test is skipped).

| Command                             | Does                                                                 |
| ----------------------------------- | -------------------------------------------------------------------- |
| `pnpm install`                      | installs the deps and the dev tooling                                |
| `pnpm test` / `pnpm run test:watch` | `node --test` over `tests/**/*.test.ts`, one file at a time          |
| `pnpm run typecheck`                | `tsc --noEmit` over `src`, `tests`, `scripts` and the example server |
| `pnpm run lint` / `pnpm run format` | `biome check .` read-only / with `--write`                           |
| `pnpm run ci`                       | typecheck + lint + test, what CI runs                                |
| `pnpm run build`                    | `tsc -p tsconfig.build.json` → `dist/`                               |
| `pnpm run example`                  | the interactive example (see above)                                  |
| `pnpm run example:build`            | type-checks and bundles `example/src` → `example/dist/bundle.js`     |
| `pnpm run example:dev`              | the same, rebuilding on change                                       |
| `pnpm run example:theme [name]`     | regenerates `example/theme.css` from a design-tokens theme           |
| `pnpm run rp` / `pnpm run rpm`      | patch / minor release, then publish to npm                           |

## License

[MIT](LICENSE)
