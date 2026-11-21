import type { Migrate } from "@marianmeres/migrate";
import {
	createMigrate as createDriverMigrate,
	type MigrateContext,
} from "@marianmeres/sqlkit/migrate";
import { type PgDb, toPgDriver } from "@marianmeres/sqlkit/pg";
import { down as down_1_0_0, up as up_1_0_0 } from "./1_0_0.ts";
import { down as down_1_1_0, up as up_1_1_0 } from "./1_1_0.ts";
import { down as down_1_2_0, up as up_1_2_0 } from "./1_2_0.ts";

const VERSION_TABLE = "__workflow_migrations";

/**
 * Builds a {@link Migrate} instance pre-loaded with the package's schema
 * versions. The caller drives it (`.up('latest')`, `.down(...)`, etc.).
 *
 * It is sqlkit's migrate wiring over `db`: a run holds an advisory lock, so two
 * processes booting at once wait for each other, and each version is applied in
 * a transaction of its own, together with its version mark.
 *
 * The active version is stored in `__workflow_migrations` (one row per change,
 * latest row wins). A table an earlier version of this package created is read
 * and continued as it is.
 *
 * @param db - a `pg.Pool`, a connected `pg.Client`, or a sqlkit `Driver` of the
 *   `pg` dialect. Never closed here.
 * @throws {TypeError} If `db` is none of the three.
 *
 * @example
 * ```ts
 * import pg from "pg";
 * import { createMigrate } from "@marianmeres/workflow";
 *
 * const pool = new pg.Pool({ ... });
 * const migrate = createMigrate(pool);
 * await migrate.up("latest");
 * ```
 */
export function createMigrate(
	db: PgDb,
	options: { logger?: (...args: unknown[]) => void } = {},
): Migrate<MigrateContext> {
	const migrate = createDriverMigrate(toPgDriver(db), {
		table: VERSION_TABLE,
		logger: options.logger,
	});

	migrate.addVersion("1.0.0", up_1_0_0, down_1_0_0);
	migrate.addVersion("1.1.0", up_1_1_0, down_1_1_0);
	migrate.addVersion("1.2.0", up_1_2_0, down_1_2_0);

	return migrate;
}
