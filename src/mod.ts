/**
 * @module @marianmeres/workflow
 *
 * Durable workflow / orchestration framework for long-lived state machines.
 * Built on PostgreSQL. Instances persist across process restarts, sleep for
 * days waiting for a signal or a timer, and resume from disk via
 * {@link https://www.npmjs.com/package/@marianmeres/fsm | @marianmeres/fsm}'s `fromSnapshot`.
 * Effects run as {@link https://www.npmjs.com/package/@marianmeres/steve | @marianmeres/steve}
 * jobs (transactional outbox). The scheduler and inbox correlator are driven
 * by {@link https://www.npmjs.com/package/@marianmeres/cron | @marianmeres/cron}.
 * Every statement runs through
 * {@link https://www.npmjs.com/package/@marianmeres/sqlkit | @marianmeres/sqlkit},
 * which also runs the schema migrations
 * ({@link https://www.npmjs.com/package/@marianmeres/migrate | @marianmeres/migrate}).
 *
 * Ships no domain code — userland brings the definitions, handlers, and
 * matchers. The framework provides the dispatch core and the durability story.
 *
 * @example
 * ```typescript
 * import pg from "pg";
 * import { Jobs } from "@marianmeres/steve";
 * import { Cron } from "@marianmeres/cron";
 * import { createMigrate, Workflow } from "@marianmeres/workflow";
 *
 * // `db` is a pg.Pool, a connected pg.Client, or a sqlkit Driver. Give the
 * // same one to Jobs and Workflow: they then share transactions, so a job is
 * // enqueued in the same transaction as the instance write it belongs to.
 * const pool = new pg.Pool({ /* ... *\/ });
 * await createMigrate(pool).up("latest");
 *
 * // `autoCleanup` runs steve's reaper, which is what turns a crashed worker
 * // into an `expired` job the framework can re-dispatch. Without it such a
 * // job stays `running` forever and its instance never moves again.
 * const jobs = new Jobs({ db: pool, autoCleanup: true });
 * const wf = new Workflow({
 *     db: pool,
 *     jobs,
 *     definitions: [/* ... *\/],
 *     handlers: {/* ... *\/},
 * });
 *
 * await jobs.start(4);
 * await wf.create({ definitionId: "...", definitionVersion: "1.0.0" });
 * ```
 */

export {
	WorkflowInboxCorrelator,
	type WorkflowInboxCorrelatorOptions,
} from "./correlator.ts";
export { defKey, validateDefinition } from "./definition.ts";
export { effectJobType, JOB_TYPE_ADVANCE, PURE_ENTER_EVENT } from "./driver.ts";
export { createMigrate } from "./migrations/index.ts";
export { getHistory } from "./persistence/history.ts";
export { WorkflowRegistry } from "./registry.ts";
export {
	type SchedulerTickResult,
	WorkflowScheduler,
	type WorkflowSchedulerOptions,
} from "./scheduler.ts";
export {
	type AdvanceJobPayload,
	type AdvanceKind,
	DEFAULT_TENANT_ID,
	type EffectJobPayload,
	EXECUTION_STATE,
	type ExecutionState,
	type Handler,
	type HandlerArgs,
	type HandlerResult,
	HISTORY_EVENT,
	type HistoryEventType,
	type HistoryRow,
	type InboxRow,
	JOB_TYPE_EFFECT_PREFIX,
	type Matcher,
	type MatcherArgs,
	type NodeMeta,
	type WorkflowContext,
	type WorkflowDefinition,
	type WorkflowFSMConfig,
	type WorkflowInstanceRow,
	type WorkflowSnapshot,
	type WorkflowStateConfig,
} from "./types.ts";
export { Workflow, type WorkflowOptions } from "./workflow.ts";
