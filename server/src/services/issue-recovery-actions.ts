import { and, asc, desc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  routineRuns,
} from "@paperclipai/db";
import type {
  IssueRecoveryAction,
  IssueRecoveryActionKind,
  IssueRecoveryActionOwnerType,
  IssueRecoveryActionOutcome,
  IssueRecoveryActionStatus,
} from "@paperclipai/shared";

const ACTIVE_RECOVERY_ACTION_STATUSES = ["active", "escalated"] as const satisfies readonly IssueRecoveryActionStatus[];
const LIVE_HEARTBEAT_RUN_STATUSES = ["queued", "running", "scheduled_retry"] as const;
const LIVE_WAKE_REQUEST_STATUSES = ["queued", "deferred_issue_execution"] as const;
const SAFE_ROUTINE_RUN_STATUSES = ["issue_created", "failed"] as const;
const AUTH_CONFIG_CREDIT_ERROR_CODES = new Set([
  "claude_auth_required",
  "configuration_incomplete",
  "provider_quota",
  "insufficient_credits",
  "credit_exhausted",
]);
const MAX_UPSERT_RETRIES = 3;

type IssueRecoveryActionRow = typeof issueRecoveryActions.$inferSelect;
type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type DbOrTransaction = Db | DbTransaction;

export type UpsertIssueRecoveryActionInput = {
  companyId: string;
  sourceIssueId: string;
  recoveryIssueId?: string | null;
  kind: IssueRecoveryActionKind;
  ownerType?: IssueRecoveryActionOwnerType;
  ownerAgentId?: string | null;
  ownerUserId?: string | null;
  previousOwnerAgentId?: string | null;
  returnOwnerAgentId?: string | null;
  cause: string;
  fingerprint: string;
  evidence?: Record<string, unknown>;
  nextAction: string;
  wakePolicy?: Record<string, unknown> | null;
  monitorPolicy?: Record<string, unknown> | null;
  maxAttempts?: number | null;
  timeoutAt?: Date | null;
  lastAttemptAt?: Date | null;
};

export type ResolveIssueRecoveryActionInput = {
  companyId: string;
  sourceIssueId: string;
  actionId?: string | null;
  kind?: IssueRecoveryActionKind | null;
  cause?: string | null;
  fingerprint?: string | null;
  status: Extract<IssueRecoveryActionStatus, "resolved" | "cancelled">;
  outcome: IssueRecoveryActionOutcome;
  resolutionNote?: string | null;
};

export type RecoveryActionReconciliationCategory =
  | "safe_false_positive_terminal_reconciliation"
  | "live_work_requiring_retry"
  | "auth_config_credit_blocker"
  | "ambiguous_manual_review";

export type RecoveryActionReconciliationItem = {
  actionId: string;
  sourceIssueId: string;
  sourceIdentifier: string;
  cause: string;
  latestRunErrorCode: string | null;
  category: RecoveryActionReconciliationCategory;
  disposition: "reconcile" | "preserve";
  reason: string;
  nextAction: string;
  applied: boolean;
  routineRunId: string | null;
  routineRunStatus: string | null;
};

export type RecoveryActionReconciliationReport = {
  companyId: string;
  dryRun: boolean;
  summary: {
    total: number;
    safeFalsePositiveTerminalReconciliation: number;
    liveWorkRequiringRetry: number;
    authConfigCreditBlocker: number;
    ambiguousManualReview: number;
    reconciled: number;
    preserved: number;
  };
  items: RecoveryActionReconciliationItem[];
};

function toReadModel(row: IssueRecoveryActionRow): IssueRecoveryAction {
  return {
    id: row.id,
    companyId: row.companyId,
    sourceIssueId: row.sourceIssueId,
    recoveryIssueId: row.recoveryIssueId,
    kind: row.kind as IssueRecoveryAction["kind"],
    status: row.status as IssueRecoveryAction["status"],
    ownerType: row.ownerType as IssueRecoveryAction["ownerType"],
    ownerAgentId: row.ownerAgentId,
    ownerUserId: row.ownerUserId,
    previousOwnerAgentId: row.previousOwnerAgentId,
    returnOwnerAgentId: row.returnOwnerAgentId,
    cause: row.cause,
    fingerprint: row.fingerprint,
    evidence: row.evidence,
    nextAction: row.nextAction,
    wakePolicy: row.wakePolicy,
    monitorPolicy: row.monitorPolicy,
    attemptCount: row.attemptCount,
    maxAttempts: row.maxAttempts,
    timeoutAt: row.timeoutAt,
    lastAttemptAt: row.lastAttemptAt,
    outcome: row.outcome as IssueRecoveryAction["outcome"],
    resolutionNote: row.resolutionNote,
    resolvedAt: row.resolvedAt,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

function isUniqueRecoveryActionConflict(error: unknown) {
  const maybe = error as { code?: string; constraint?: string; message?: string } | null;
  return Boolean(
    maybe &&
      maybe.code === "23505" &&
      (
        maybe.constraint === "issue_recovery_actions_active_source_uq" ||
        maybe.constraint === "issue_recovery_actions_active_fingerprint_uq" ||
        typeof maybe.message === "string" && (
          maybe.message.includes("issue_recovery_actions_active_source_uq") ||
          maybe.message.includes("issue_recovery_actions_active_fingerprint_uq")
        )
      ),
  );
}

export function issueRecoveryActionService(db: Db) {
  const upsertQueues = new Map<string, Promise<void>>();

  async function runExclusiveUpsert<T>(
    input: UpsertIssueRecoveryActionInput,
    task: () => Promise<T>,
  ): Promise<T> {
    const key = `${input.companyId}:${input.sourceIssueId}`;
    const previous = upsertQueues.get(key) ?? Promise.resolve();
    let release: () => void = () => {};
    const current = new Promise<void>((resolve) => {
      release = resolve;
    });
    const next = previous.catch(() => undefined).then(() => current);
    upsertQueues.set(key, next);

    await previous.catch(() => undefined);
    try {
      return await task();
    } finally {
      release();
      if (upsertQueues.get(key) === next) {
        upsertQueues.delete(key);
      }
    }
  }

  async function getActiveForIssue(companyId: string, sourceIssueId: string): Promise<IssueRecoveryAction | null> {
    const row = await db
      .select()
      .from(issueRecoveryActions)
      .where(
        and(
          eq(issueRecoveryActions.companyId, companyId),
          eq(issueRecoveryActions.sourceIssueId, sourceIssueId),
          inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
        ),
      )
      .orderBy(desc(issueRecoveryActions.updatedAt))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    return row ? toReadModel(row) : null;
  }

  async function listActiveForIssues(companyId: string, sourceIssueIds: string[]) {
    if (sourceIssueIds.length === 0) return new Map<string, IssueRecoveryAction>();
    const rows = await db
      .select()
      .from(issueRecoveryActions)
      .where(
        and(
          eq(issueRecoveryActions.companyId, companyId),
          inArray(issueRecoveryActions.sourceIssueId, [...new Set(sourceIssueIds)]),
          inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
        ),
      )
      .orderBy(desc(issueRecoveryActions.updatedAt));
    const result = new Map<string, IssueRecoveryAction>();
    for (const row of rows) {
      if (!result.has(row.sourceIssueId)) result.set(row.sourceIssueId, toReadModel(row));
    }
    return result;
  }

  async function retryUpsertSourceScoped(
    input: UpsertIssueRecoveryActionInput,
    retryCount: number,
    error?: unknown,
  ): Promise<IssueRecoveryAction> {
    if (retryCount >= MAX_UPSERT_RETRIES) {
      if (error) throw error;
      throw new Error(
        `Failed to upsert active recovery action for issue ${input.sourceIssueId} after ${MAX_UPSERT_RETRIES} retries`,
      );
    }
    return upsertSourceScopedUnlocked(input, retryCount + 1);
  }

  async function upsertSourceScopedUnlocked(
    input: UpsertIssueRecoveryActionInput,
    retryCount = 0,
  ): Promise<IssueRecoveryAction> {
    const existing = await getActiveForIssue(input.companyId, input.sourceIssueId);
    const now = new Date();
    const ownerType = input.ownerType ?? (input.ownerAgentId ? "agent" : "board");
    if (existing) {
      const [updated] = await db
        .update(issueRecoveryActions)
        .set({
          recoveryIssueId: input.recoveryIssueId ?? null,
          kind: input.kind,
          status: "active",
          ownerType,
          ownerAgentId: input.ownerAgentId ?? null,
          ownerUserId: input.ownerUserId ?? null,
          previousOwnerAgentId: input.previousOwnerAgentId ?? existing.previousOwnerAgentId,
          returnOwnerAgentId: input.returnOwnerAgentId ?? existing.returnOwnerAgentId,
          cause: input.cause,
          fingerprint: input.fingerprint,
          evidence: input.evidence ?? existing.evidence,
          nextAction: input.nextAction,
          wakePolicy: input.wakePolicy ?? null,
          monitorPolicy: input.monitorPolicy ?? null,
          attemptCount: existing.attemptCount + 1,
          maxAttempts: input.maxAttempts ?? null,
          timeoutAt: input.timeoutAt ?? null,
          lastAttemptAt: input.lastAttemptAt ?? now,
          outcome: null,
          resolutionNote: null,
          resolvedAt: null,
          updatedAt: now,
        })
        .where(
          and(
            eq(issueRecoveryActions.id, existing.id),
            inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
          ),
        )
        .returning();
      if (!updated) {
        return retryUpsertSourceScoped(input, retryCount);
      }
      return toReadModel(updated!);
    }

    try {
      const [created] = await db
        .insert(issueRecoveryActions)
        .values({
          companyId: input.companyId,
          sourceIssueId: input.sourceIssueId,
          recoveryIssueId: input.recoveryIssueId ?? null,
          kind: input.kind,
          status: "active",
          ownerType,
          ownerAgentId: input.ownerAgentId ?? null,
          ownerUserId: input.ownerUserId ?? null,
          previousOwnerAgentId: input.previousOwnerAgentId ?? null,
          returnOwnerAgentId: input.returnOwnerAgentId ?? null,
          cause: input.cause,
          fingerprint: input.fingerprint,
          evidence: input.evidence ?? {},
          nextAction: input.nextAction,
          wakePolicy: input.wakePolicy ?? null,
          monitorPolicy: input.monitorPolicy ?? null,
          attemptCount: 1,
          maxAttempts: input.maxAttempts ?? null,
          timeoutAt: input.timeoutAt ?? null,
          lastAttemptAt: input.lastAttemptAt ?? now,
        })
        .returning();
      return toReadModel(created!);
    } catch (error) {
      if (!isUniqueRecoveryActionConflict(error)) throw error;
      return retryUpsertSourceScoped(input, retryCount, error);
    }
  }

  async function upsertSourceScoped(
    input: UpsertIssueRecoveryActionInput,
  ): Promise<IssueRecoveryAction> {
    return runExclusiveUpsert(input, () => upsertSourceScopedUnlocked(input));
  }

  async function resolveActiveForIssue(
    input: ResolveIssueRecoveryActionInput,
    dbOrTx: DbOrTransaction = db,
  ): Promise<IssueRecoveryAction | null> {
    const now = new Date();
    const predicates = [
      eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, input.sourceIssueId),
      inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
    ];
    if (input.actionId) {
      predicates.push(eq(issueRecoveryActions.id, input.actionId));
    }
    if (input.kind) {
      predicates.push(eq(issueRecoveryActions.kind, input.kind));
    }
    if (input.cause) {
      predicates.push(eq(issueRecoveryActions.cause, input.cause));
    }
    if (input.fingerprint) {
      predicates.push(eq(issueRecoveryActions.fingerprint, input.fingerprint));
    }

    const [updated] = await dbOrTx
      .update(issueRecoveryActions)
      .set({
        status: input.status,
        outcome: input.outcome,
        resolutionNote: input.resolutionNote ?? null,
        resolvedAt: now,
        updatedAt: now,
      })
      .where(and(...predicates))
      .returning();

    return updated ? toReadModel(updated) : null;
  }

  async function classifyForReconciliation(
    companyId: string,
    actionId: string,
    dbOrTx: DbOrTransaction = db,
  ): Promise<RecoveryActionReconciliationItem | null> {
    const row = await dbOrTx
      .select({ action: issueRecoveryActions, issue: issues })
      .from(issueRecoveryActions)
      .innerJoin(issues, and(
        eq(issues.id, issueRecoveryActions.sourceIssueId),
        eq(issues.companyId, issueRecoveryActions.companyId),
      ))
      .where(and(
        eq(issueRecoveryActions.id, actionId),
        eq(issueRecoveryActions.companyId, companyId),
        inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
      ))
      .then((rows) => rows[0] ?? null);
    if (!row) return null;

    const routineRun = row.issue.originKind === "routine_execution" && row.issue.originRunId
      ? await dbOrTx
          .select()
          .from(routineRuns)
          .where(and(
            eq(routineRuns.id, row.issue.originRunId),
            eq(routineRuns.companyId, companyId),
            eq(routineRuns.linkedIssueId, row.issue.id),
          ))
          .then((rows) => rows[0] ?? null)
      : null;
    const base = {
      actionId: row.action.id,
      sourceIssueId: row.issue.id,
      sourceIdentifier: row.issue.identifier ?? row.issue.id,
      cause: row.action.cause,
      latestRunErrorCode: typeof row.action.evidence?.latestRunErrorCode === "string"
        ? row.action.evidence.latestRunErrorCode
        : null,
      applied: false,
      routineRunId: routineRun?.id ?? null,
      routineRunStatus: routineRun?.status ?? null,
    };

    const liveRun = await dbOrTx
      .select({ id: heartbeatRuns.id })
      .from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.companyId, companyId),
        inArray(heartbeatRuns.status, [...LIVE_HEARTBEAT_RUN_STATUSES]),
        or(
          row.issue.executionRunId ? eq(heartbeatRuns.id, row.issue.executionRunId) : undefined,
          eq(sql<string>`coalesce(
            ${heartbeatRuns.contextSnapshot} ->> 'issueId',
            ${heartbeatRuns.contextSnapshot} ->> 'taskId'
          )`, row.issue.id),
        ),
      ))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    const liveWake = await dbOrTx
      .select({ id: agentWakeupRequests.id })
      .from(agentWakeupRequests)
      .where(and(
        eq(agentWakeupRequests.companyId, companyId),
        inArray(agentWakeupRequests.status, [...LIVE_WAKE_REQUEST_STATUSES]),
        isNull(agentWakeupRequests.runId),
        eq(sql<string>`coalesce(
          ${agentWakeupRequests.payload} ->> 'issueId',
          ${agentWakeupRequests.payload} ->> 'taskId',
          ${agentWakeupRequests.payload} -> '_paperclipWakeContext' ->> 'issueId',
          ${agentWakeupRequests.payload} -> '_paperclipWakeContext' ->> 'taskId'
        )`, row.issue.id),
      ))
      .limit(1)
      .then((rows) => rows[0] ?? null);

    if (liveRun || liveWake) {
      return {
        ...base,
        category: "live_work_requiring_retry",
        disposition: "preserve",
        reason: liveRun
          ? "The source issue has a queued, running, or scheduled-retry heartbeat run."
          : "The source issue has a queued execution wake request.",
        nextAction: "Allow the live retry path to finish, then re-run reconciliation.",
      };
    }

    if (row.issue.status === "done" || row.issue.status === "cancelled") {
      return {
        ...base,
        category: "safe_false_positive_terminal_reconciliation",
        disposition: "reconcile",
        reason: `The source issue is terminal (${row.issue.status}).`,
        nextAction: "Resolve the stale recovery action without changing the source issue.",
      };
    }

    if (
      row.action.cause === "configuration_incomplete" ||
      row.action.cause === "provider_quota" ||
      (base.latestRunErrorCode && AUTH_CONFIG_CREDIT_ERROR_CODES.has(base.latestRunErrorCode))
    ) {
      return {
        ...base,
        category: "auth_config_credit_blocker",
        disposition: "preserve",
        reason: `The recovery evidence identifies an operator-owned blocker (${base.latestRunErrorCode ?? row.action.cause}).`,
        nextAction: "Repair authentication, configuration, quota, or credits before explicitly retrying or resolving the recovery action.",
      };
    }

    if (
      row.issue.status === "blocked" &&
      row.issue.originKind === "routine_execution" &&
      routineRun &&
      SAFE_ROUTINE_RUN_STATUSES.includes(routineRun.status as (typeof SAFE_ROUTINE_RUN_STATUSES)[number])
    ) {
      return {
        ...base,
        category: "safe_false_positive_terminal_reconciliation",
        disposition: "reconcile",
        reason: routineRun.status === "issue_created"
          ? "The blocked routine execution has no live retry path and its routine run is awaiting terminal failure reconciliation."
          : "The blocked routine execution belongs to an already failed routine run and has no live retry path.",
        nextAction: routineRun.status === "issue_created"
          ? "Mark the routine run failed and resolve the stale recovery action."
          : "Resolve the stale recovery action without changing the blocked source issue.",
      };
    }

    return {
      ...base,
      category: "ambiguous_manual_review",
      disposition: "preserve",
      reason: "Paperclip cannot prove that the source work is terminal or that a safe retry path exists.",
      nextAction: "Inspect the source issue and linked run evidence, then use the owner-authorized per-issue recovery resolution path.",
    };
  }

  async function reconcileCompanyBacklog(input: {
    companyId: string;
    dryRun?: boolean;
  }): Promise<RecoveryActionReconciliationReport> {
    const dryRun = input.dryRun !== false;
    const actionIds = await db
      .select({ id: issueRecoveryActions.id })
      .from(issueRecoveryActions)
      .innerJoin(issues, and(
        eq(issues.id, issueRecoveryActions.sourceIssueId),
        eq(issues.companyId, issueRecoveryActions.companyId),
      ))
      .where(and(
        eq(issueRecoveryActions.companyId, input.companyId),
        inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
      ))
      .orderBy(asc(issues.identifier), asc(issueRecoveryActions.id));

    const items: RecoveryActionReconciliationItem[] = [];
    for (const { id } of actionIds) {
      const preview = await classifyForReconciliation(input.companyId, id);
      if (!preview) continue;
      if (dryRun || preview.disposition !== "reconcile") {
        items.push(preview);
        continue;
      }

      const applied = await db.transaction(async (tx) => {
        let current = await classifyForReconciliation(input.companyId, id, tx);
        if (!current || current.disposition !== "reconcile") return current;
        if (current.routineRunStatus === "issue_created" && current.routineRunId) {
          await tx
            .update(routineRuns)
            .set({
              status: "failed",
              failureReason: "Execution issue remained blocked after recovery reconciliation",
              completedAt: new Date(),
              updatedAt: new Date(),
            })
            .where(and(
              eq(routineRuns.id, current.routineRunId),
              eq(routineRuns.companyId, input.companyId),
              eq(routineRuns.linkedIssueId, current.sourceIssueId),
              eq(routineRuns.status, "issue_created"),
            ));
          current = await classifyForReconciliation(input.companyId, id, tx);
          if (!current || current.disposition !== "reconcile") return current;
        }

        const resolved = await resolveActiveForIssue({
          companyId: input.companyId,
          sourceIssueId: current.sourceIssueId,
          actionId: current.actionId,
          status: current.routineRunId ? "resolved" : "cancelled",
          outcome: current.routineRunId ? "false_positive" : "cancelled",
          resolutionNote: current.reason,
        }, tx);
        return resolved ? { ...current, applied: true } : current;
      });
      if (applied) items.push(applied);
    }

    const count = (category: RecoveryActionReconciliationCategory) =>
      items.filter((item) => item.category === category).length;
    return {
      companyId: input.companyId,
      dryRun,
      summary: {
        total: items.length,
        safeFalsePositiveTerminalReconciliation: count("safe_false_positive_terminal_reconciliation"),
        liveWorkRequiringRetry: count("live_work_requiring_retry"),
        authConfigCreditBlocker: count("auth_config_credit_blocker"),
        ambiguousManualReview: count("ambiguous_manual_review"),
        reconciled: items.filter((item) => item.applied).length,
        preserved: items.filter((item) => !item.applied).length,
      },
      items,
    };
  }

  return {
    classifyForReconciliation,
    getActiveForIssue,
    listActiveForIssues,
    reconcileCompanyBacklog,
    resolveActiveForIssue,
    upsertSourceScoped,
  };
}
