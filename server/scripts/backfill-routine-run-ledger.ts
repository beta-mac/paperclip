/**
 * One-time reconciliation for routine run ledgers lost before AIAA-2485:
 * dispatch used to create an execution issue on a root DB connection while the
 * routine_runs / routine / trigger state transaction rolled back, leaving
 * `issues.origin_run_id` pointing at a missing routine_runs row and stale
 * `last_triggered_at` / `last_fired_at`.
 *
 * Usage:
 *   tsx scripts/backfill-routine-run-ledger.ts [--dry-run] [--company <id>]
 *
 * Safe to run repeatedly: existing routine_runs rows are never modified and
 * only missing rows are inserted; routine/trigger summaries only move forward.
 */
import { and, desc, eq, inArray, isNotNull } from "drizzle-orm";
import {
  createDb,
  issues,
  routineRuns,
  routines,
  routineTriggers,
} from "../../packages/db/src/index.js";
import { loadConfig } from "../src/config.js";

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const OPEN_ISSUE_STATUSES = new Set(["backlog", "todo", "in_progress", "in_review", "blocked"]);

function hasFlag(name: string): boolean {
  return process.argv.includes(name);
}

function parseFlag(name: string): string | null {
  const index = process.argv.indexOf(name);
  if (index < 0) return null;
  const value = process.argv[index + 1];
  return value && !value.startsWith("--") ? value : null;
}

function issueStatusToRunStatus(status: string): {
  status: string;
  failureReason: string | null;
  completedAt: Date | null;
} {
  if (status === "done") return { status: "completed", failureReason: null, completedAt: null };
  if (status === "blocked" || status === "cancelled") {
    return { status: "failed", failureReason: `Execution issue moved to ${status}`, completedAt: null };
  }
  if (OPEN_ISSUE_STATUSES.has(status)) return { status: "issue_created", failureReason: null, completedAt: null };
  return { status: "issue_created", failureReason: null, completedAt: null };
}

async function main() {
  const config = loadConfig();
  const dbUrl =
    process.env.DATABASE_URL?.trim()
    || config.databaseUrl
    || `postgres://paperclip:paperclip@127.0.0.1:${config.embeddedPostgresPort}/paperclip`;
  const db = createDb(dbUrl);
  const dryRun = hasFlag("--dry-run");
  const companyId = parseFlag("--company");

  const issueConditions = [
    eq(issues.originKind, "routine_execution"),
    isNotNull(issues.originRunId),
  ];
  if (companyId) issueConditions.push(eq(issues.companyId, companyId));

  const candidateIssues = await db
    .select({
      id: issues.id,
      companyId: issues.companyId,
      identifier: issues.identifier,
      title: issues.title,
      status: issues.status,
      originId: issues.originId,
      originRunId: issues.originRunId,
      responsibleUserId: issues.responsibleUserId,
      createdAt: issues.createdAt,
      updatedAt: issues.updatedAt,
      completedAt: issues.completedAt,
    })
    .from(issues)
    .where(and(...issueConditions));

  const runIds = [...new Set(candidateIssues.map((issue) => issue.originRunId!))];
  const existingRuns = runIds.length
    ? await db
        .select({ id: routineRuns.id })
        .from(routineRuns)
        .where(inArray(routineRuns.id, runIds))
    : [];
  const existingRunIds = new Set(existingRuns.map((run) => run.id));

  const missing = candidateIssues.filter((issue) =>
    UUID_PATTERN.test(issue.originId ?? "") && !existingRunIds.has(issue.originRunId!),
  );
  if (missing.length === 0) {
    console.log("No missing routine run ledger rows found; nothing to backfill.");
    return;
  }

  const routineIds = [...new Set(missing.map((issue) => issue.originId!))];
  const routineRows = await db
    .select()
    .from(routines)
    .where(inArray(routines.id, routineIds));
  const routinesById = new Map(routineRows.map((routine) => [routine.id, routine]));
  const triggerRows = await db
    .select()
    .from(routineTriggers)
    .where(and(inArray(routineTriggers.routineId, routineIds), eq(routineTriggers.kind, "schedule")))
    .orderBy(desc(routineTriggers.createdAt));
  const triggerByRoutine = new Map<string, typeof triggerRows[number]>();
  for (const trigger of triggerRows) {
    if (!triggerByRoutine.has(trigger.routineId)) triggerByRoutine.set(trigger.routineId, trigger);
  }

  const inserts: Array<typeof routineRuns.$inferInsert> = [];
  const skipped: string[] = [];
  for (const issue of missing) {
    const routine = routinesById.get(issue.originId!);
    if (!routine) {
      skipped.push(`${issue.identifier ?? issue.id}: routine ${issue.originId} not found`);
      continue;
    }
    const mapped = issueStatusToRunStatus(issue.status);
    const completedAt = mapped.status === "completed"
      ? issue.completedAt ?? issue.updatedAt ?? issue.createdAt
      : mapped.status === "failed"
        ? issue.updatedAt ?? issue.createdAt
        : null;
    const trigger = triggerByRoutine.get(routine.id) ?? null;
    inserts.push({
      id: issue.originRunId!,
      companyId: issue.companyId,
      routineId: routine.id,
      triggerId: trigger?.id ?? null,
      source: "schedule",
      status: mapped.status,
      triggeredAt: issue.createdAt,
      routineRevisionId: routine.latestRevisionId,
      responsibleUserId: issue.responsibleUserId ?? routine.responsibleUserId ?? null,
      linkedIssueId: issue.id,
      failureReason: mapped.failureReason,
      completedAt,
      createdAt: issue.createdAt,
      updatedAt: completedAt ?? issue.updatedAt ?? issue.createdAt,
    });
  }

  console.log(`${dryRun ? "[dry-run] " : ""}Backfilling ${inserts.length} missing routine run row(s):`);
  for (const run of inserts) {
    const issue = missing.find((candidate) => candidate.originRunId === run.id)!;
    console.log(
      `- ${issue.identifier ?? issue.id} ${issue.status} -> run ${run.id} routine ${run.routineId} triggeredAt=${run.triggeredAt.toISOString()}`,
    );
  }
  for (const reason of skipped) console.log(`- skipped: ${reason}`);
  if (dryRun || inserts.length === 0) return;

  const affectedRoutineIds = [...new Set(inserts.map((run) => run.routineId!))];
  await db.transaction(async (tx) => {
    for (const run of inserts) {
      await tx.insert(routineRuns).values(run).onConflictDoNothing();
    }

    for (const routineId of affectedRoutineIds) {
      const [latestRun] = await tx
        .select({
          triggeredAt: routineRuns.triggeredAt,
          linkedIssueId: routineRuns.linkedIssueId,
        })
        .from(routineRuns)
        .where(eq(routineRuns.routineId, routineId))
        .orderBy(desc(routineRuns.triggeredAt), desc(routineRuns.createdAt))
        .limit(1);
      if (!latestRun) continue;
      const [routine] = await tx.select().from(routines).where(eq(routines.id, routineId));
      if (!routine) continue;
      const lastTriggeredAt = !routine.lastTriggeredAt || latestRun.triggeredAt > routine.lastTriggeredAt
        ? latestRun.triggeredAt
        : routine.lastTriggeredAt;
      const lastEnqueuedAt = latestRun.linkedIssueId
        && (!routine.lastEnqueuedAt || latestRun.triggeredAt > routine.lastEnqueuedAt)
        ? latestRun.triggeredAt
        : routine.lastEnqueuedAt;
      if (lastTriggeredAt !== routine.lastTriggeredAt || lastEnqueuedAt !== routine.lastEnqueuedAt) {
        await tx.update(routines).set({
          lastTriggeredAt,
          lastEnqueuedAt,
          updatedAt: new Date(),
        }).where(eq(routines.id, routineId));
      }

      const triggers = await tx
        .select()
        .from(routineTriggers)
        .where(and(eq(routineTriggers.routineId, routineId), eq(routineTriggers.kind, "schedule")));
      for (const trigger of triggers) {
        const [latestFired] = await tx
          .select({
            triggeredAt: routineRuns.triggeredAt,
            linkedIssueId: routineRuns.linkedIssueId,
          })
          .from(routineRuns)
          .where(and(eq(routineRuns.routineId, routineId), eq(routineRuns.triggerId, trigger.id)))
          .orderBy(desc(routineRuns.triggeredAt), desc(routineRuns.createdAt))
          .limit(1);
        if (!latestFired) continue;
        if (trigger.lastFiredAt && latestFired.triggeredAt <= trigger.lastFiredAt) continue;
        await tx.update(routineTriggers).set({
          lastFiredAt: latestFired.triggeredAt,
          lastResult: latestFired.linkedIssueId
            ? `Created execution issue ${latestFired.linkedIssueId}`
            : trigger.lastResult,
          updatedAt: new Date(),
        }).where(eq(routineTriggers.id, trigger.id));
      }
    }
  });

  console.log(`Backfilled ${inserts.length} routine run row(s) across ${affectedRoutineIds.length} routine(s).`);
  for (const routineId of affectedRoutineIds) {
    const [latestRun] = await db
      .select({
        id: routineRuns.id,
        status: routineRuns.status,
        triggeredAt: routineRuns.triggeredAt,
        linkedIssueId: routineRuns.linkedIssueId,
      })
      .from(routineRuns)
      .where(eq(routineRuns.routineId, routineId))
      .orderBy(desc(routineRuns.triggeredAt), desc(routineRuns.createdAt))
      .limit(1);
    console.log(`- routine ${routineId} latest run: ${latestRun?.id} ${latestRun?.status} ${latestRun?.triggeredAt.toISOString()}`);
  }
}

void main().catch((error) => {
  const message = error instanceof Error ? error.message : String(error);
  console.error(`Routine run ledger backfill failed: ${message}`);
  process.exitCode = 1;
});
