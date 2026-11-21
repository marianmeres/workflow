import { type Driver, insert, json, sql } from "@marianmeres/sqlkit";
import { type PgDb, toPgDriver } from "@marianmeres/sqlkit/pg";
import type { HistoryEventType, HistoryRow } from "../types.ts";

/**
 * Appends a single audit row to `__workflow_history`. Call this inside the
 * `db.transaction()` callback of the state change it describes: a statement
 * issued there is part of that transaction.
 */
export async function appendHistory(
	db: Driver,
	input: {
		tenant_id: string;
		instance_id: string;
		event_type: HistoryEventType;
		from_node?: string | null;
		to_node?: string | null;
		data?: Record<string, unknown>;
	},
): Promise<void> {
	await db.query(
		insert("__workflow_history", {
			tenant_id: input.tenant_id,
			instance_id: input.instance_id,
			event_type: input.event_type,
			from_node: input.from_node ?? null,
			to_node: input.to_node ?? null,
			data: json(input.data ?? {}),
		}),
	);
}

/**
 * Reads the audit log for an instance in chronological order (oldest first).
 * Useful for `/admin/workflows`-style observability surfaces and tests.
 *
 * @param db - a `pg.Pool`, a connected `pg.Client`, or a sqlkit `Driver` of the
 *   `pg` dialect — what {@link Workflow} takes as its `db`
 * @param instance_id - id of the instance whose history to read
 * @param limit - max rows to return; default `200`
 */
export async function getHistory(
	db: PgDb,
	instance_id: string,
	limit: number = 200,
): Promise<HistoryRow[]> {
	const { rows } = await toPgDriver(db).query<HistoryRow>(
		sql`SELECT id, tenant_id, instance_id, at, event_type, from_node, to_node, data
		      FROM __workflow_history
		     WHERE instance_id = ${instance_id}
		     ORDER BY at, id
		     LIMIT ${limit}`,
	);
	return rows;
}
