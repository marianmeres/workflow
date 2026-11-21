import assert from "node:assert/strict";
import { test } from "node:test";
import { Jobs } from "@marianmeres/steve";
import type pg from "pg";
import { createMigrate, JOB_TYPE_ADVANCE, Workflow } from "../src/mod.ts";
import { createPg, pgConfigured, resetSchema } from "./_pg.ts";
import { waitUntil } from "./_util.ts";
import {
	makeDigestCapture,
	makeDigestHandlers,
	weeklyDigestV1,
} from "./fixtures/weekly-digest.ts";

const columns = async (pool: pg.Pool, table: string): Promise<string[]> => {
	const { rows } = await pool.query<{ column_name: string }>(
		`SELECT column_name FROM information_schema.columns
		 WHERE table_schema = current_schema() AND table_name = $1`,
		[table],
	);
	return rows.map((r) => r.column_name);
};

const indexes = async (pool: pg.Pool, table: string): Promise<string[]> => {
	const { rows } = await pool.query<{ indexname: string }>(
		`SELECT indexname FROM pg_indexes WHERE tablename = $1`,
		[table],
	);
	return rows.map((r) => r.indexname);
};

const TABLES = ["__workflow_instances", "__workflow_inbox", "__workflow_history"];

const STALE_PENDING_IDX = "__workflow_instances_stale_pending_idx";

test("migration 1.1.0: renames project_id -> tenant_id, preserving data", {
	skip: !pgConfigured(),
}, async () => {
	const pool = createPg();
	try {
		await resetSchema(pool);

		// Stop at 1.0.0 — the pre-rename schema.
		await createMigrate(pool).up("1.0.0");
		for (const t of TABLES) {
			const cols = await columns(pool, t);
			assert.ok(cols.includes("project_id"), `${t} should start with project_id`);
			assert.ok(!cols.includes("tenant_id"), `${t} should not yet have tenant_id`);
		}

		// Seed legacy data.
		const {
			rows: [seeded],
		} = await pool.query<{ id: string }>(
			`INSERT INTO __workflow_instances
					(project_id, definition_id, definition_version, cursor, execution_state)
				 VALUES ('acme', 'def', '1.0.0', 'start', 'pending')
				 RETURNING id`,
		);
		await pool.query(
			`INSERT INTO __workflow_history (project_id, instance_id, event_type)
				 VALUES ('acme', $1, 'created')`,
			[seeded.id],
		);
		await pool.query(
			`INSERT INTO __workflow_inbox (project_id, source, correlation_token, payload)
				 VALUES ('acme', 'email', 'tok-1', '{"a":1}'::jsonb)`,
		);

		// Upgrade.
		await createMigrate(pool).up("latest");
		for (const t of TABLES) {
			const cols = await columns(pool, t);
			assert.ok(
				cols.includes("tenant_id"),
				`${t} should have tenant_id after upgrade`,
			);
			assert.ok(
				!cols.includes("project_id"),
				`${t} should have dropped project_id`,
			);
		}

		// Data survived the rename, under the new column.
		const inst = await pool.query(
			`SELECT tenant_id, definition_id FROM __workflow_instances WHERE id = $1`,
			[seeded.id],
		);
		assert.deepStrictEqual(inst.rows[0].tenant_id, "acme");
		assert.deepStrictEqual(inst.rows[0].definition_id, "def");

		const hist = await pool.query(
			`SELECT tenant_id FROM __workflow_history WHERE instance_id = $1`,
			[seeded.id],
		);
		assert.deepStrictEqual(hist.rows[0].tenant_id, "acme");

		const inbox = await pool.query(
			`SELECT tenant_id, correlation_token FROM __workflow_inbox`,
		);
		assert.deepStrictEqual(inbox.rows[0].tenant_id, "acme");
		assert.deepStrictEqual(inbox.rows[0].correlation_token, "tok-1");
	} finally {
		await pool.end();
	}
});

test("migration 1.1.0: idempotent, and reversible via down()", {
	skip: !pgConfigured(),
}, async () => {
	const pool = createPg();
	try {
		await resetSchema(pool);
		await createMigrate(pool).up("latest");

		// Re-running the rename against an already-renamed schema is a no-op.
		await createMigrate(pool).up("latest");
		for (const t of TABLES) {
			assert.ok((await columns(pool, t)).includes("tenant_id"));
		}

		await pool.query(
			`INSERT INTO __workflow_instances
					(tenant_id, definition_id, definition_version, cursor, execution_state)
				 VALUES ('acme', 'def', '1.0.0', 'start', 'pending')`,
		);

		// down() rolls the rename back without losing data.
		await createMigrate(pool).down("1.0.0");
		for (const t of TABLES) {
			const cols = await columns(pool, t);
			assert.ok(cols.includes("project_id"), `${t} should be back to project_id`);
			assert.ok(
				!cols.includes("tenant_id"),
				`${t} should no longer have tenant_id`,
			);
		}
		const { rows } = await pool.query(`SELECT project_id FROM __workflow_instances`);
		assert.deepStrictEqual(rows[0].project_id, "acme");
	} finally {
		await pool.end();
	}
});

test("migration 1.1.0: the rename guard ignores other schemas", {
	skip: !pgConfigured(),
}, async () => {
	// The second schema is the session's own `pg_temp_N` — the only schema a
	// test role is guaranteed to be able to create a table in. `max: 1` keeps
	// the temp table and the migration on one connection (temp schemas are
	// session-local), and the explicit `search_path` puts `pg_temp` *last* so
	// unqualified DDL still resolves to the current schema.
	const pool = createPg({ max: 1 });
	try {
		await resetSchema(pool);
		await pool.query(`SET search_path = "$user", public, pg_temp`);
		// Same table name in another schema, already carrying the *target*
		// column: a guard blind to `table_schema` reads that as "already
		// migrated" and skips the rename in the schema that needs it.
		await pool.query(`CREATE TEMP TABLE __workflow_instances (tenant_id text)`);

		await createMigrate(pool).up("1.0.0");
		assert.ok((await columns(pool, "__workflow_instances")).includes("project_id"));

		await createMigrate(pool).up("latest");
		const cols = await columns(pool, "__workflow_instances");
		assert.ok(cols.includes("tenant_id"), "the current schema must be renamed");
		assert.ok(!cols.includes("project_id"));
	} finally {
		await pool.end();
	}
});

test("migration 1.2.0: adds the seq fence + stale-pending index, reversible via down('1.1.0')", {
	skip: !pgConfigured(),
}, async () => {
	const pool = createPg();
	try {
		await resetSchema(pool);

		await createMigrate(pool).up("1.1.0");
		assert.ok(!(await columns(pool, "__workflow_instances")).includes("seq"));
		assert.ok(
			!(await indexes(pool, "__workflow_instances")).includes(STALE_PENDING_IDX),
		);

		await createMigrate(pool).up("latest");
		assert.ok((await columns(pool, "__workflow_instances")).includes("seq"));
		assert.ok(
			(await indexes(pool, "__workflow_instances")).includes(STALE_PENDING_IDX),
		);

		// Pre-existing rows migrate in at the fence's zero point.
		const { rows } = await pool.query<{ seq: number }>(
			`INSERT INTO __workflow_instances
					(tenant_id, definition_id, definition_version, cursor, execution_state)
				 VALUES ('acme', 'def', '1.0.0', 'start', 'pending')
				 RETURNING seq`,
		);
		assert.deepStrictEqual(rows[0].seq, 0);

		await createMigrate(pool).down("1.1.0");
		assert.ok(!(await columns(pool, "__workflow_instances")).includes("seq"));
		assert.ok(
			!(await indexes(pool, "__workflow_instances")).includes(STALE_PENDING_IDX),
		);
		assert.ok((await columns(pool, "__workflow_instances")).includes("tenant_id"));
	} finally {
		await pool.end();
	}
});

test("upgrade path: a version table an earlier release created is continued as it is", {
	skip: !pgConfigured(),
}, async () => {
	const pool = createPg();
	try {
		await resetSchema(pool);

		// A 2.0.x deployment: the schema at 1.1.0, and the version table as that
		// release created it itself — a `serial` id, where the table created today
		// has an identity column. Nothing rewrites it on upgrade.
		await createMigrate(pool).up("1.1.0");
		await pool.query(`DROP TABLE __workflow_migrations`);
		await pool.query(
			`CREATE TABLE __workflow_migrations (
				id          serial      PRIMARY KEY,
				version     text        NULL,
				created_at  timestamptz NOT NULL DEFAULT now()
			)`,
		);
		await pool.query(
			`INSERT INTO __workflow_migrations (version) VALUES ('1.0.0'), ('1.1.0')`,
		);

		const migrate = createMigrate(pool);
		assert.deepStrictEqual(await migrate.getActiveVersion(), "1.1.0");
		assert.deepStrictEqual(await migrate.up("latest"), 1);
		assert.ok((await columns(pool, "__workflow_instances")).includes("seq"));

		const { rows } = await pool.query<{ version: string }>(
			`SELECT version FROM __workflow_migrations ORDER BY id`,
		);
		assert.deepStrictEqual(
			rows.map((r) => r.version),
			["1.0.0", "1.1.0", "1.2.0"],
		);
		// Up to date: a second run finds nothing to do.
		assert.deepStrictEqual(await createMigrate(pool).up("latest"), 0);
	} finally {
		await pool.end();
	}
});

test("upgrade path: an in-flight job with a legacy project_id payload still advances", {
	skip: !pgConfigured(),
}, async () => {
	const pool = createPg();
	await resetSchema(pool);
	await createMigrate(pool).up("latest");

	const capture = makeDigestCapture();
	const jobs = new Jobs({ db: pool, pollTimeoutMs: 50 });
	// Constructing the Workflow is the point here: it registers the
	// `workflow.advance` + `workflow.effect.*` handlers on `jobs`. The test
	// then drives it purely through the queue, never touching the instance.
	new Workflow({
		db: pool,
		jobs,
		tenantId: "legacy-payload",
		definitions: [weeklyDigestV1],
		handlers: makeDigestHandlers(capture),
	});

	// Seed the instance directly so the *first* advance is the legacy-shaped
	// one — mimicking a job enqueued by 1.0.x and still queued at upgrade.
	const {
		rows: [inst],
	} = await pool.query<{ id: string }>(
		`INSERT INTO __workflow_instances
				(tenant_id, definition_id, definition_version, cursor, context, execution_state)
			 VALUES ('legacy-payload', 'weekly_digest', '1.0.0', 'fetch_content', '{}'::jsonb, 'pending')
			 RETURNING id`,
	);

	// Note the `project_id` key — what a pre-rename enqueue wrote.
	await jobs.create(JOB_TYPE_ADVANCE, {
		project_id: "legacy-payload",
		instance_id: inst.id,
	});

	await jobs.start(2);
	try {
		const done = await waitUntil(async () => {
			const { rows } = await pool.query<{ execution_state: string }>(
				`SELECT execution_state FROM __workflow_instances WHERE id = $1`,
				[inst.id],
			);
			return rows[0]?.execution_state === "completed" ? rows[0] : null;
		});
		assert.deepStrictEqual(done.execution_state, "completed");
		assert.deepStrictEqual(capture.sentEmails.length, 1);

		// History must carry the tenant resolved from the legacy key — without
		// the fallback this insert would violate NOT NULL and the job would
		// retry until exhausted.
		const { rows } = await pool.query<{ tenant_id: string }>(
			`SELECT DISTINCT tenant_id FROM __workflow_history WHERE instance_id = $1`,
			[inst.id],
		);
		assert.deepStrictEqual(
			rows.map((r) => r.tenant_id),
			["legacy-payload"],
		);
	} finally {
		await jobs.stop();
		await pool.end();
	}
});
