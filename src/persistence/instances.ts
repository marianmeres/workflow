import { type Driver, inList, insert, json, raw, sql, update } from "@marianmeres/sqlkit";
import {
	EXECUTION_STATE,
	type ExecutionState,
	type WorkflowContext,
	type WorkflowInstanceRow,
} from "../types.ts";

const TABLE = "__workflow_instances";

/** Every column of a {@link WorkflowInstanceRow}, in the order a read returns them. */
const COLUMNS = [
	"id",
	"tenant_id",
	"definition_id",
	"definition_version",
	"cursor",
	"previous_cursor",
	"context",
	"execution_state",
	"wake_at",
	"correlation_token",
	"seq",
	"created_at",
	"updated_at",
] as const;

const SELECT_COLUMNS = raw(COLUMNS.join(", "));

/**
 * Inserts a new workflow instance row in `execution_state='pending'` at the
 * provided cursor (typically `def.fsm.initial`). Caller is responsible for
 * enqueuing the first `workflow.advance` job.
 */
export async function createInstance(
	db: Driver,
	input: {
		tenant_id: string;
		definition_id: string;
		definition_version: string;
		cursor: string;
		context: WorkflowContext;
		correlation_token?: string | null;
	},
): Promise<WorkflowInstanceRow> {
	const { rows } = await db.query<WorkflowInstanceRow>(
		insert(
			TABLE,
			{
				tenant_id: input.tenant_id,
				definition_id: input.definition_id,
				definition_version: input.definition_version,
				cursor: input.cursor,
				context: json(input.context),
				execution_state: EXECUTION_STATE.PENDING,
				correlation_token: input.correlation_token ?? null,
			},
			{ returning: COLUMNS },
		),
	);
	return rows[0];
}

/** Reads a workflow instance by id, or `null` if not found. No lock. */
export async function findInstance(
	db: Driver,
	id: string,
): Promise<WorkflowInstanceRow | null> {
	const { rows } = await db.query<WorkflowInstanceRow>(
		sql`SELECT ${SELECT_COLUMNS} FROM __workflow_instances WHERE id = ${id}`,
	);
	return rows[0] ?? null;
}

/**
 * Loads with a row-level lock, held until the transaction this is called in ends
 * — call it inside a `db.transaction()` callback. Outside one the statement is its
 * own transaction, and the lock is gone the moment it returns.
 */
export async function lockInstance(
	db: Driver,
	id: string,
): Promise<WorkflowInstanceRow | null> {
	const { rows } = await db.query<WorkflowInstanceRow>(
		sql`SELECT ${SELECT_COLUMNS} FROM __workflow_instances WHERE id = ${id} FOR UPDATE`,
	);
	return rows[0] ?? null;
}

/**
 * Partial-update of a workflow instance row. Only fields present in `patch`
 * are written; `updated_at` is bumped automatically.
 *
 * `options.bumpSeq` advances the fencing token in the same `UPDATE` — set it on
 * settle-point writes, so every job issued against the pre-write row becomes
 * recognizably stale.
 */
export async function updateInstance(
	db: Driver,
	id: string,
	patch: {
		cursor?: string;
		previous_cursor?: string | null;
		context?: WorkflowContext;
		execution_state?: ExecutionState;
		wake_at?: Date | null;
		correlation_token?: string | null;
	},
	options: { bumpSeq?: boolean } = {},
): Promise<WorkflowInstanceRow> {
	// An `undefined` key is left out of the `SET` list; `null` is written as NULL.
	const { rows } = await db.query<WorkflowInstanceRow>(
		update(
			TABLE,
			{
				cursor: patch.cursor,
				previous_cursor: patch.previous_cursor,
				context: patch.context === undefined ? undefined : json(patch.context),
				execution_state: patch.execution_state,
				wake_at: patch.wake_at,
				correlation_token: patch.correlation_token,
				seq: options.bumpSeq ? raw("seq + 1") : undefined,
				updated_at: raw("now()"),
			},
			{ id },
			{ returning: COLUMNS },
		),
	);
	return rows[0];
}

/** The minimum a scheduler poke needs: who to poke, and the fence to poke with. */
export interface InstancePoke {
	id: string;
	seq: number;
}

/**
 * Instances whose timer has expired. Read-only on purpose: the scheduler only
 * pokes an advance per row, and the advance — which re-checks the due-ness under
 * the row lock — is what writes the state and clears `wake_at`. A row poked but
 * not yet advanced stays due and is poked again next tick; the fence turns the
 * duplicate into a no-op. Nothing is left stranded by a crash mid-tick.
 */
export async function selectDueWakeUps(
	db: Driver,
	tenant_id: string,
	limit: number = 100,
): Promise<InstancePoke[]> {
	const { rows } = await db.query<InstancePoke>(
		sql`SELECT id, seq FROM __workflow_instances
		     WHERE tenant_id = ${tenant_id}
		       AND execution_state = ${EXECUTION_STATE.WAITING}
		       AND wake_at IS NOT NULL
		       AND wake_at <= now()
		     ORDER BY wake_at
		     LIMIT ${limit}`,
	);
	return rows;
}

/**
 * Instances stuck in `pending` for longer than `older_than_sec`: rows with no
 * `start` advance left to move them. `retry()` enqueues once its transaction
 * has committed, so a crash in between leaves one; so does a `start` job that
 * was consumed without effect — claimed by a `Jobs` with no handler for it, or,
 * on a queue with a database connection of its own, out of attempts before the
 * transaction that created the row had committed.
 *
 * Only meaningful because `create()` and `retry()` are the sole producers of
 * `pending`: every other write path settles the row into a state this scan
 * ignores. A row that is merely waiting on a slow queue is re-poked too,
 * harmlessly — the second advance to reach it is fenced out.
 */
export async function selectStalePending(
	db: Driver,
	tenant_id: string,
	older_than_sec: number,
	limit: number = 100,
): Promise<InstancePoke[]> {
	const { rows } = await db.query<InstancePoke>(
		sql`SELECT id, seq FROM __workflow_instances
		     WHERE tenant_id = ${tenant_id}
		       AND execution_state = ${EXECUTION_STATE.PENDING}
		       AND updated_at < now() - make_interval(secs => ${older_than_sec}::float8)
		     ORDER BY updated_at
		     LIMIT ${limit}`,
	);
	return rows;
}

const TERMINAL_STATES = inList([
	EXECUTION_STATE.COMPLETED,
	EXECUTION_STATE.FAILED,
	EXECUTION_STATE.CANCELLED,
]);

/**
 * Finds the live (non-terminal) instance owning this correlation token, if any.
 * Used by the inbox correlator — the instance may be in any live execution
 * state, not just `waiting`: a signal that arrives early is deferred, not
 * dropped.
 *
 * The contract is one live instance per token; `ORDER BY created_at` only makes
 * a violation deterministic (oldest wins) rather than arbitrary. Does not lock —
 * the advance re-reads under a lock and is fenced by `seq`.
 */
export async function findByCorrelation(
	db: Driver,
	tenant_id: string,
	correlation_token: string,
): Promise<WorkflowInstanceRow | null> {
	const { rows } = await db.query<WorkflowInstanceRow>(
		sql`SELECT ${SELECT_COLUMNS} FROM __workflow_instances
		     WHERE tenant_id = ${tenant_id}
		       AND correlation_token = ${correlation_token}
		       AND execution_state NOT IN ${TERMINAL_STATES}
		     ORDER BY created_at
		     LIMIT 1`,
	);
	return rows[0] ?? null;
}

/**
 * Finds the most recent terminal instance owning this correlation token, if any.
 * Only consulted when {@link findByCorrelation} misses, to tell "the instance is
 * over" apart from "nobody ever owned this token".
 *
 * Note that a *completed* or *cancelled* instance has its token cleared, so in
 * practice this finds the failed ones.
 */
export async function findTerminalByCorrelation(
	db: Driver,
	tenant_id: string,
	correlation_token: string,
): Promise<WorkflowInstanceRow | null> {
	const { rows } = await db.query<WorkflowInstanceRow>(
		sql`SELECT ${SELECT_COLUMNS} FROM __workflow_instances
		     WHERE tenant_id = ${tenant_id}
		       AND correlation_token = ${correlation_token}
		       AND execution_state IN ${TERMINAL_STATES}
		     ORDER BY created_at DESC
		     LIMIT 1`,
	);
	return rows[0] ?? null;
}
