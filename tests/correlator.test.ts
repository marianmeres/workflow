import assert from "node:assert/strict";
import { test } from "node:test";
import { Cron } from "@marianmeres/cron";
import { toPgDriver } from "@marianmeres/sqlkit/pg";
import { Jobs } from "@marianmeres/steve";
import type pg from "pg";
import { type JobEnqueuer, runAdvance } from "../src/driver.ts";
import {
	type AdvanceJobPayload,
	createMigrate,
	EXECUTION_STATE,
	getHistory,
	type Handler,
	type InboxRow,
	type Matcher,
	Workflow,
	WorkflowInboxCorrelator,
	type WorkflowInstanceRow,
} from "../src/mod.ts";
import { createPg, pgConfigured, resetSchema } from "./_pg.ts";
import { waitUntil } from "./_util.ts";
import {
	makeHandlers,
	stockReplenishmentCooldownV1,
	stockReplenishmentV1,
} from "./fixtures/stock-replenishment.ts";

const PG = pgConfigured();

/** Records what the driver would enqueue instead of touching steve. */
function recordingEnqueuer() {
	const effects: Array<{ handler: string; seq?: number }> = [];
	const enqueuer: JobEnqueuer = {
		enqueueAdvance: () => Promise.resolve(),
		enqueueEffect: (_handler, payload) => {
			effects.push(payload);
			return Promise.resolve();
		},
	};
	return { effects, enqueuer };
}

/** Intercepts the pokes the correlator would hand to steve. */
function interceptPokes(workflow: Workflow): AdvanceJobPayload[] {
	const pokes: AdvanceJobPayload[] = [];
	workflow.enqueueAdvance = (payload) => {
		pokes.push(payload);
		return Promise.resolve();
	};
	return pokes;
}

const instanceRow = async (pool: pg.Pool, id: string) => {
	const { rows } = await pool.query<WorkflowInstanceRow>(
		`SELECT * FROM __workflow_instances WHERE id = $1`,
		[id],
	);
	return rows[0];
};

const inboxRow = async (pool: pg.Pool, id: string) => {
	const { rows } = await pool.query<InboxRow>(
		`SELECT * FROM __workflow_inbox WHERE id = $1`,
		[id],
	);
	return rows[0];
};

function setup(input: {
	pool: pg.Pool;
	tenantId: string;
	handlers?: Record<string, Handler>;
	matchers?: Record<string, Matcher>;
}) {
	const base = makeHandlers();
	const jobs = new Jobs({ db: input.pool, pollTimeoutMs: 50 });
	const cron = new Cron({ db: input.pool, pollTimeoutMs: 50 });
	const workflow = new Workflow({
		db: input.pool,
		jobs,
		tenantId: input.tenantId,
		definitions: [stockReplenishmentV1, stockReplenishmentCooldownV1],
		handlers: input.handlers ?? base.handlers,
		matchers: input.matchers ?? base.matchers,
	});
	return {
		jobs,
		cron,
		workflow,
		correlator: new WorkflowInboxCorrelator({ cron, workflow }),
	};
}

/**
 * Seeds an instance and drives it — without steve, one `runAdvance` at a time —
 * up to its first suspending node. Returns that parked row plus a `run()` that
 * applies further advance payloads the same way.
 */
async function park(
	pool: pg.Pool,
	workflow: Workflow,
	input: { definitionId: string; correlationToken: string | null },
) {
	const tenant_id = workflow.tenantId;
	const { effects, enqueuer } = recordingEnqueuer();
	const { rows } = await pool.query<WorkflowInstanceRow>(
		`INSERT INTO __workflow_instances
			(tenant_id, definition_id, definition_version, cursor, context,
			 execution_state, correlation_token)
		 VALUES ($1, $2, '1.0.0', 'detect_low_stock', '{}'::jsonb, 'pending', $3)
		 RETURNING id, seq`,
		[tenant_id, input.definitionId, input.correlationToken],
	);
	const id = rows[0].id;

	const run = (patch: Omit<AdvanceJobPayload, "tenant_id" | "instance_id">) =>
		runAdvance(toPgDriver(pool), workflow.registry, enqueuer, {
			tenant_id,
			instance_id: id,
			...patch,
		});
	const last = () => effects[effects.length - 1];

	await run({ kind: "start", expected_seq: rows[0].seq });
	await run({
		kind: "effect",
		expected_seq: last().seq,
		outcome: "LOW",
		handler: last().handler,
	});
	await run({
		kind: "effect",
		expected_seq: last().seq,
		outcome: "SENT",
		handler: last().handler,
	});

	return { id, run, last, row: () => instanceRow(pool, id) };
}

test("early signal: deferred while the instance runs, delivered once it waits", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	let release = () => {};
	const gate = new Promise<void>((r) => (release = r));
	const { handlers } = makeHandlers();
	const { jobs, workflow, correlator } = setup({
		pool,
		tenantId: "early",
		handlers: {
			...handlers,
			sendOrderEmail: async (args) => {
				await gate;
				return await handlers.sendOrderEmail(args);
			},
		},
	});
	await jobs.start(2);

	try {
		const correlationToken = crypto.randomUUID();
		const inst = await workflow.create({
			definitionId: "stock_replenishment",
			definitionVersion: "1.0.0",
			correlationToken,
		});

		// The reply lands while the send step is still in flight.
		await waitUntil(async () => {
			const row = await workflow.find(inst.id);
			return row?.cursor === "send_order" &&
				row.execution_state === EXECUTION_STATE.RUNNING
				? row
				: null;
		});
		const signal = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "yes please" },
		});

		assert.deepStrictEqual(await correlator.tickOnce(), 0);
		assert.deepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);
		assert.deepStrictEqual(
			(await workflow.find(inst.id))?.execution_state,
			EXECUTION_STATE.RUNNING,
		);

		release();
		await waitUntil(async () => {
			const row = await workflow.find(inst.id);
			return row?.execution_state === EXECUTION_STATE.WAITING ? row : null;
		});

		assert.deepStrictEqual(await correlator.tickOnce(), 1);

		const final = await waitUntil(async () => {
			const row = await workflow.find(inst.id);
			return row?.execution_state === EXECUTION_STATE.COMPLETED ? row : null;
		});
		assert.deepStrictEqual(final.cursor, "_end_ok");
		assert.notDeepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);
	} finally {
		release();
		await jobs.stop();
		await pool.end();
	}
});

test("timer-only node: a signal during the cooldown is deferred, not delivered", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	try {
		const { workflow, correlator } = setup({ pool, tenantId: "cooldown" });
		const pokes = interceptPokes(workflow);
		const correlationToken = crypto.randomUUID();
		const inst = await park(pool, workflow, {
			definitionId: "stock_replenishment_cooldown",
			correlationToken,
		});

		const parked = await inst.row();
		assert.deepStrictEqual(parked.cursor, "cooldown");
		assert.deepStrictEqual(parked.execution_state, EXECUTION_STATE.WAITING);

		const signal = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "yes please" },
		});

		// `cooldown` has no MATCHED edge — delivering here would fail the instance.
		assert.deepStrictEqual(await correlator.tickOnce(), 0);
		assert.deepStrictEqual(pokes.length, 0);
		assert.deepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);
		const survived = await inst.row();
		assert.deepStrictEqual(survived.execution_state, EXECUTION_STATE.WAITING);
		assert.deepStrictEqual(survived.cursor, "cooldown");

		// The cooldown expires; now the instance is at the real wait point.
		// The timer has to be genuinely due: the scheduler tick only pokes, so
		// the advance is what re-checks `wake_at` before applying TIMEOUT.
		await pool.query(
			`UPDATE __workflow_instances SET wake_at = now() - interval '1 second' WHERE id = $1`,
			[inst.id],
		);
		await inst.run({
			kind: "timeout",
			expected_seq: survived.seq,
			outcome: "TIMEOUT",
		});
		assert.deepStrictEqual((await inst.row()).cursor, "await_reply");

		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.deepStrictEqual(pokes.length, 1);
		await inst.run(pokes[0]);

		assert.deepStrictEqual((await inst.row()).cursor, "classify_reply");
		assert.notDeepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);
	} finally {
		await pool.end();
	}
});

test("delivery: the correlator only pokes; the advance settles it atomically", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	try {
		const { workflow, correlator } = setup({ pool, tenantId: "deliver" });
		const pokes = interceptPokes(workflow);
		const correlationToken = crypto.randomUUID();
		const inst = await park(pool, workflow, {
			definitionId: "stock_replenishment",
			correlationToken,
		});
		const waiting = await inst.row();
		assert.deepStrictEqual(waiting.cursor, "await_reply");

		const signal = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "yes please" },
		});

		// Two ticks before the poke is consumed: the row is still unprocessed,
		// so the second tick re-pokes it.
		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.deepStrictEqual(pokes.length, 2);
		assert.deepStrictEqual(pokes[0].kind, "signal");
		assert.deepStrictEqual(pokes[0].inbox_id, signal.id);
		assert.deepStrictEqual(pokes[0].expected_seq, waiting.seq);
		assert.deepStrictEqual(pokes[0].outcome, undefined);

		// The correlator wrote nothing: no history, no instance row change.
		assert.deepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);
		const untouched = await inst.row();
		assert.deepStrictEqual(untouched.execution_state, EXECUTION_STATE.WAITING);
		assert.deepStrictEqual(untouched.seq, waiting.seq);

		await inst.run(pokes[0]);

		const delivered = await inst.row();
		assert.deepStrictEqual(delivered.cursor, "classify_reply");
		assert.deepStrictEqual(delivered.seq, waiting.seq + 1);
		assert.notDeepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);

		const received = (await getHistory(pool, inst.id)).find(
			(h) => h.event_type === "signal_received",
		);
		assert.ok(received, "expected a signal_received history row");
		assert.deepStrictEqual(received.from_node, "await_reply");
		assert.deepStrictEqual(received.data.inbox_id, signal.id);
		assert.deepStrictEqual(received.data.source, "email");

		// The duplicate poke is fenced out — no second delivery.
		await inst.run(pokes[1]);
		const after = await inst.row();
		assert.deepStrictEqual(after.seq, delivered.seq);
		assert.deepStrictEqual(
			(await getHistory(pool, inst.id)).filter(
				(h) => h.event_type === "signal_received",
			).length,
			1,
		);
	} finally {
		await pool.end();
	}
});

test("two signals for one token: the second waits its turn instead of being dropped", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	try {
		const { workflow, correlator } = setup({ pool, tenantId: "duplicate" });
		const pokes = interceptPokes(workflow);
		const correlationToken = crypto.randomUUID();
		const inst = await park(pool, workflow, {
			definitionId: "stock_replenishment",
			correlationToken,
		});

		const first = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "yes please" },
		});
		const second = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "...and one more thing" },
		});

		// One poke per instance per tick.
		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.deepStrictEqual(pokes.length, 1);
		assert.deepStrictEqual(pokes[0].inbox_id, first.id);
		assert.deepStrictEqual((await inboxRow(pool, second.id)).processed_at, null);

		await inst.run(pokes[0]);
		assert.notDeepStrictEqual((await inboxRow(pool, first.id)).processed_at, null);

		// Instance is running the classify step — the second signal keeps waiting.
		assert.deepStrictEqual(await correlator.tickOnce(), 0);
		assert.deepStrictEqual((await inboxRow(pool, second.id)).processed_at, null);

		await inst.run({
			kind: "effect",
			expected_seq: inst.last().seq,
			outcome: "CONFIRMED",
			handler: inst.last().handler,
		});
		await inst.run({
			kind: "effect",
			expected_seq: inst.last().seq,
			outcome: "OK",
			handler: inst.last().handler,
		});
		assert.deepStrictEqual(
			(await inst.row()).execution_state,
			EXECUTION_STATE.COMPLETED,
		);

		// No live instance owns the token any more: resolved, not retried forever.
		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.notDeepStrictEqual((await inboxRow(pool, second.id)).processed_at, null);
		assert.deepStrictEqual(pokes.length, 1);
	} finally {
		await pool.end();
	}
});

test("matcher that throws is retried on the next tick", { skip: !PG }, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	try {
		let calls = 0;
		const { workflow, correlator } = setup({
			pool,
			tenantId: "matcher-throw",
			matchers: {
				matchEmailReply: () => {
					if (calls++ === 0) {
						throw new Error("simulated transient lookup failure");
					}
					return true;
				},
			},
		});
		const pokes = interceptPokes(workflow);
		const correlationToken = crypto.randomUUID();
		const inst = await park(pool, workflow, {
			definitionId: "stock_replenishment",
			correlationToken,
		});

		const signal = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "yes please" },
		});

		assert.deepStrictEqual(await correlator.tickOnce(), 0);
		assert.deepStrictEqual(pokes.length, 0);
		assert.deepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);

		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.deepStrictEqual(pokes.length, 1);
		assert.deepStrictEqual(pokes[0].inbox_id, signal.id);

		await inst.run(pokes[0]);
		assert.deepStrictEqual((await inst.row()).cursor, "classify_reply");
	} finally {
		await pool.end();
	}
});

test("matcher whose own statement fails: deferred alone, the tick goes on", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	try {
		// A matcher that reads through the driver it shares with the workflow runs
		// inside the tick's transaction, and on Postgres one failed statement aborts
		// a transaction. The correlator runs each matcher in a savepoint, so the
		// failure costs that matcher's row a tick and nothing else.
		const db = toPgDriver(pool);
		const { workflow, correlator } = setup({
			pool,
			tenantId: "matcher-sql-fail",
			matchers: {
				matchEmailReply: async () => {
					await db.query("SELECT 1 FROM __no_such_table__");
					return true;
				},
			},
		});
		const pokes = interceptPokes(workflow);
		const correlationToken = crypto.randomUUID();
		await park(pool, workflow, {
			definitionId: "stock_replenishment",
			correlationToken,
		});

		const failing = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "yes please" },
		});
		// Claimed second (`ORDER BY received_at`). Nobody owns its token, so the tick
		// resolves it by marking it processed: a write in the very transaction the
		// matcher's failure would otherwise have aborted.
		const stray = await workflow.appendInbox({
			source: "email",
			correlationToken: crypto.randomUUID(),
			payload: {},
		});

		assert.deepStrictEqual(await correlator.tickOnce(), 1);
		assert.deepStrictEqual(pokes.length, 0);
		assert.deepStrictEqual((await inboxRow(pool, failing.id)).processed_at, null);
		assert.ok((await inboxRow(pool, stray.id)).processed_at);
	} finally {
		await pool.end();
	}
});

test("handler-set correlation token: applied at the settle point, null clears it", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	let release = () => {};
	const gate = new Promise<void>((r) => (release = r));
	const { handlers } = makeHandlers();
	const { jobs, workflow, correlator } = setup({
		pool,
		tenantId: "handler-token",
		handlers: {
			...handlers,
			// The Message-ID only exists once the mail has actually been sent.
			sendOrderEmail: () => ({
				outcome: "SENT",
				data: { messageId: "msg-42" },
				correlationToken: "msg-42",
			}),
			aiClassifyReply: () => ({ outcome: "CONFIRMED", correlationToken: null }),
			persistOrder: async (args) => {
				await gate;
				return await handlers.persistOrder(args);
			},
		},
	});
	await jobs.start(2);

	try {
		const inst = await workflow.create({
			definitionId: "stock_replenishment",
			definitionVersion: "1.0.0",
		});
		assert.deepStrictEqual(inst.correlation_token, null);

		const waiting = await waitUntil(async () => {
			const row = await workflow.find(inst.id);
			return row?.execution_state === EXECUTION_STATE.WAITING ? row : null;
		});
		assert.deepStrictEqual(waiting.cursor, "await_reply");
		assert.deepStrictEqual(waiting.correlation_token, "msg-42");

		const transition = (await getHistory(pool, inst.id)).find(
			(h) => h.event_type === "transition" && h.data.outcome === "SENT",
		);
		assert.ok(transition, "expected a transition history row for the SENT outcome");
		assert.deepStrictEqual(transition.data.correlation_token, "msg-42");

		// The wait point is now reachable by the token the handler produced.
		const signal = await workflow.appendInbox({
			source: "email",
			correlationToken: "msg-42",
			payload: { body: "yes please" },
		});
		assert.deepStrictEqual(await correlator.tickOnce(), 1);

		const cleared = await waitUntil(async () => {
			const row = await workflow.find(inst.id);
			return row?.cursor === "write_order" ? row : null;
		});
		assert.deepStrictEqual(cleared.execution_state, EXECUTION_STATE.RUNNING);
		assert.deepStrictEqual(cleared.correlation_token, null);

		release();
		const final = await waitUntil(async () => {
			const row = await workflow.find(inst.id);
			return row?.execution_state === EXECUTION_STATE.COMPLETED ? row : null;
		});
		assert.deepStrictEqual(final.cursor, "_end_ok");
		assert.notDeepStrictEqual((await inboxRow(pool, signal.id)).processed_at, null);
	} finally {
		release();
		await jobs.stop();
		await pool.end();
	}
});

test("no live owner: the row is marked processed on the first tick", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	try {
		const { workflow, correlator } = setup({ pool, tenantId: "no-owner" });
		const pokes = interceptPokes(workflow);

		const orphan = await workflow.appendInbox({
			source: "email",
			correlationToken: crypto.randomUUID(),
			payload: { body: "who?" },
		});

		const correlationToken = crypto.randomUUID();
		const inst = await park(pool, workflow, {
			definitionId: "stock_replenishment",
			correlationToken,
		});
		await pool.query(
			`UPDATE __workflow_instances SET execution_state = 'failed' WHERE id = $1`,
			[inst.id],
		);
		const late = await workflow.appendInbox({
			source: "email",
			correlationToken,
			payload: { body: "too late" },
		});

		assert.deepStrictEqual(await correlator.tickOnce(), 2);
		assert.deepStrictEqual(pokes.length, 0);
		assert.notDeepStrictEqual((await inboxRow(pool, orphan.id)).processed_at, null);
		assert.notDeepStrictEqual((await inboxRow(pool, late.id)).processed_at, null);

		const rejected = (await getHistory(pool, inst.id)).find(
			(h) => h.event_type === "signal_rejected",
		);
		assert.ok(rejected, "expected a signal_rejected history row");
		assert.deepStrictEqual(rejected.data.inbox_id, late.id);
		assert.deepStrictEqual(rejected.data.reason, "instance is failed");
	} finally {
		await pool.end();
	}
});
