/**
 * The database is a sqlkit driver: what `db` takes, and what follows from the
 * driver carrying its transactions in the calling context.
 *
 * The second half is the one that matters for durability. A `Jobs` on the same
 * pool, client or driver as the `Workflow` shares its transactions, so a job
 * enqueued inside one is part of it — the instance write and the job that
 * continues it land together or not at all. A `Jobs` with a database connection
 * of its own inserts outside it, which is where the `seq` fence earns its keep.
 * Both wirings are supported; the tests pin down what each one does.
 *
 * No queue is ever started here: the jobs are counted in `__job`, not run.
 */

import assert from "node:assert/strict";
import { test } from "node:test";
import { createPgDriver, type PgDb, toPgDriver } from "@marianmeres/sqlkit/pg";
import { Jobs } from "@marianmeres/steve";
import type pg from "pg";
import { runAdvance } from "../src/driver.ts";
import {
	type AdvanceJobPayload,
	createMigrate,
	EXECUTION_STATE,
	effectJobType,
	getHistory,
	JOB_TYPE_ADVANCE,
	Workflow,
} from "../src/mod.ts";
import { createPg, createPgClient, pgConfigured, resetSchema } from "./_pg.ts";
import { makeHandlers, stockReplenishmentV1 } from "./fixtures/stock-replenishment.ts";

const PG = pgConfigured();

const CREATE = { definitionId: "stock_replenishment", definitionVersion: "1.0.0" };

function workflowOn(db: PgDb, jobs: Jobs, tenantId: string): Workflow {
	return new Workflow({
		db,
		jobs,
		tenantId,
		definitions: [stockReplenishmentV1],
		...makeHandlers(),
	});
}

const count = async (pool: pg.Pool, table: string, where = "true"): Promise<number> => {
	const { rows } = await pool.query<{ n: string }>(
		`SELECT count(*) AS n FROM ${table} WHERE ${where}`,
	);
	return Number(rows[0].n);
};

/** A transaction callback that runs `fn` and then rejects, so all of it is rolled back. */
const ROLLBACK = new Error("rollback");
const thenRollBack = (fn: () => Promise<unknown>) => async () => {
	await fn();
	throw ROLLBACK;
};
const isRollback = (e: unknown) => e === ROLLBACK;

test("db: a pool, a client and a driver are taken; anything else is a TypeError", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	const client = await createPgClient();
	try {
		await resetSchema(pool);
		await createMigrate(pool).up("latest");

		// A pool becomes sqlkit's one driver for that pool: the same object every
		// other library converting this pool gets, steve included.
		const onPool = workflowOn(pool, new Jobs({ db: pool }), "db-pool");
		assert.strictEqual(onPool.db, toPgDriver(pool));
		assert.deepStrictEqual(onPool.db.dialect, "pg");

		// A driver is taken as it is.
		const other = createPg({ max: 2 });
		try {
			const driver = createPgDriver(other);
			const onDriver = workflowOn(driver, new Jobs({ db: driver }), "db-driver");
			assert.strictEqual(onDriver.db, driver);
			const made = await onDriver.create(CREATE);
			assert.deepStrictEqual((await onDriver.find(made.id))?.id, made.id);
		} finally {
			await other.end();
		}

		// One connection: every statement takes its turn on it, transactions too.
		const onClient = workflowOn(client, new Jobs({ db: client }), "db-client");
		const made = await onClient.create(CREATE);
		assert.deepStrictEqual(
			(await onClient.find(made.id))?.execution_state,
			EXECUTION_STATE.PENDING,
		);
		assert.deepStrictEqual(
			(await getHistory(client, made.id)).map((h) => h.event_type),
			["created"],
		);
		assert.deepStrictEqual(
			await count(pool, "__job", `payload->>'instance_id' = '${made.id}'`),
			1,
		);

		// Refused at construction, not at the first query.
		const jobs = new Jobs({ db: pool });
		for (const db of [{}, "postgres://nope", { dialect: "sqlite" }]) {
			assert.throws(() => workflowOn(db as never, jobs, "db-bad"), TypeError);
		}
		// The refused constructor claimed nothing on the queue.
		workflowOn(pool, jobs, "db-good");
	} finally {
		await client.end();
		await pool.end();
	}
});

test("outbox: a queue on the workflow's driver commits its jobs with the instance write", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	try {
		await resetSchema(pool);
		await createMigrate(pool).up("latest");

		// The same pool for both: one driver, one set of transactions.
		const jobs = new Jobs({ db: pool });
		const wf = workflowOn(pool, jobs, "outbox-shared");
		const db = wf.db;

		// Committed: the instance and its start advance. (Also steve's first call
		// of the process, which must not be inside a transaction that rolls back:
		// its schema check would be rolled back with it.)
		const inst = await wf.create(CREATE);
		assert.deepStrictEqual(await count(pool, "__workflow_instances"), 1);
		assert.deepStrictEqual(await count(pool, "__job"), 1);

		// create() inside a transaction that rolls back: no row, and no job either.
		await assert.rejects(
			db.transaction(thenRollBack(() => wf.create(CREATE))),
			isRollback,
		);
		assert.deepStrictEqual(await count(pool, "__workflow_instances"), 1);
		assert.deepStrictEqual(await count(pool, "__job"), 1);

		// The advance dispatches an effect. Rolled back, the row has not moved and
		// the effect job does not exist: nothing can run a side effect for a step
		// the instance never took.
		const start: AdvanceJobPayload = {
			tenant_id: wf.tenantId,
			instance_id: inst.id,
			kind: "start",
			expected_seq: inst.seq,
		};
		const effect = `type = '${effectJobType("checkInventory")}'`;
		await assert.rejects(
			db.transaction(thenRollBack(() => runAdvance(db, wf.registry, wf, start))),
			isRollback,
		);
		assert.deepStrictEqual((await wf.find(inst.id))?.seq, inst.seq);
		assert.deepStrictEqual(await count(pool, "__job", effect), 0);

		// Committed, they land together: the row at the next seq, one effect job
		// carrying exactly that seq.
		await runAdvance(db, wf.registry, wf, start);
		const row = await wf.find(inst.id);
		assert.deepStrictEqual(row?.execution_state, EXECUTION_STATE.RUNNING);
		const { rows } = await pool.query<{ payload: { seq: number } }>(
			`SELECT payload FROM __job WHERE ${effect}`,
		);
		assert.deepStrictEqual(
			rows.map((r) => r.payload.seq),
			[row?.seq],
		);
	} finally {
		await pool.end();
	}
});

test("outbox: a queue with a connection of its own inserts outside the transaction", {
	skip: !PG,
}, async () => {
	const pool = createPg();
	const queuePool = createPg({ max: 2 });
	try {
		await resetSchema(pool);
		await createMigrate(pool).up("latest");

		// A second pool is a second driver: steve's statements are not part of the
		// workflow's transactions.
		const jobs = new Jobs({ db: queuePool });
		const wf = workflowOn(pool, jobs, "outbox-apart");

		await assert.rejects(
			wf.db.transaction(thenRollBack(() => wf.create(CREATE))),
			isRollback,
		);
		// The instance is gone with the rollback; its start advance is not.
		assert.deepStrictEqual(await count(pool, "__workflow_instances"), 0);
		const { rows } = await pool.query<{ payload: AdvanceJobPayload }>(
			`SELECT payload FROM __job WHERE type = '${JOB_TYPE_ADVANCE}'`,
		);
		assert.deepStrictEqual(rows.length, 1);

		// Which is survivable, as it always was: the orphan throws on the missing
		// row instead of acting, steve retries it and then gives up on it.
		await assert.rejects(
			runAdvance(wf.db, wf.registry, wf, rows[0].payload),
			/instance .* not found/,
		);
	} finally {
		await queuePool.end();
		await pool.end();
	}
});
