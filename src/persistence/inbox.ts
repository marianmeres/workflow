import { type Driver, insert, json, raw, sql, update } from "@marianmeres/sqlkit";
import type { InboxRow } from "../types.ts";

const TABLE = "__workflow_inbox";

/** Every column of an {@link InboxRow}, in the order a read returns them. */
const COLUMNS = [
	"id",
	"tenant_id",
	"received_at",
	"source",
	"correlation_token",
	"payload",
	"processed_at",
] as const;

const SELECT_COLUMNS = raw(COLUMNS.join(", "));

/**
 * Inserts an external signal into `__workflow_inbox`. The correlator will
 * pick it up on its next tick and attempt to match it to a waiting instance.
 */
export async function appendInbox(
	db: Driver,
	input: {
		tenant_id: string;
		source: string;
		correlation_token: string;
		payload: Record<string, unknown>;
	},
): Promise<InboxRow> {
	const { rows } = await db.query<InboxRow>(
		insert(
			TABLE,
			{
				tenant_id: input.tenant_id,
				source: input.source,
				correlation_token: input.correlation_token,
				payload: json(input.payload),
			},
			{ returning: COLUMNS },
		),
	);
	return rows[0];
}

/**
 * Claims a batch of unprocessed inbox rows for the tenant. Uses
 * `FOR UPDATE SKIP LOCKED` so two concurrent correlator workers don't grab
 * the same row. Call it inside a `db.transaction()` callback, which either
 * marks them processed or leaves them for the next tick: the claim lasts as
 * long as that transaction.
 */
export async function claimUnprocessed(
	db: Driver,
	tenant_id: string,
	limit: number = 100,
): Promise<InboxRow[]> {
	const { rows } = await db.query<InboxRow>(
		sql`SELECT ${SELECT_COLUMNS} FROM __workflow_inbox
		     WHERE tenant_id = ${tenant_id}
		       AND processed_at IS NULL
		     ORDER BY received_at
		     LIMIT ${limit}
		     FOR UPDATE SKIP LOCKED`,
	);
	return rows;
}

/**
 * Loads a single inbox row with a row-level lock, held until the transaction
 * this is called in ends. Used by the advance to mark delivery in the same
 * transaction as the transition it triggers.
 */
export async function lockInboxRow(db: Driver, id: string): Promise<InboxRow | null> {
	const { rows } = await db.query<InboxRow>(
		sql`SELECT ${SELECT_COLUMNS} FROM __workflow_inbox WHERE id = ${id} FOR UPDATE`,
	);
	return rows[0] ?? null;
}

/** Marks an inbox row as processed (sets `processed_at = now()`). */
export async function markProcessed(db: Driver, id: string): Promise<void> {
	await db.query(update(TABLE, { processed_at: raw("now()") }, { id }));
}
