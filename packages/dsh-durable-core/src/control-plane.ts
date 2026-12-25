import { SESSION_FORMAT_VERSION, type SessionId } from '@deepseek-ai/dsh-session';
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionPersistenceNotFoundError,
  type SessionPersistence,
} from '@deepseek-ai/dsh-session-persistence';
import type { CompactSessionResult } from './compaction.ts';
import { UnknownToolCallError, type DurablePolicyRuntime } from './durable-policy-plugin.ts';
import {
  EntityRevisionConflictError,
  EntityValidationError,
  type DurableEntityStore,
} from './entities.ts';
import type { DurableHarness } from './harness.ts';
import type { DurableTaskScheduler } from './scheduler.ts';
import type { DurableSubagentCoordinator } from './subagent.ts';
import { ToolApprovalError, type DurableToolApprovalLedger } from './tool-approval.ts';
import { NoResumableTurnError, TurnAlreadyActiveError, type DurableTurnRunner } from './turn-runner.ts';

export interface ControlPlaneAuthScope {
  readonly tenantId?: string;
  readonly allowedSessionIds?: ReadonlySet<string> | readonly string[];
  readonly canAccessSession?: (sessionId: string) => boolean;
}

export type ControlPlaneAuthResult =
  | ({ readonly ok: true } & ControlPlaneAuthScope)
  | { readonly ok: false; readonly status?: number; readonly error?: string };

export function hasAuthScope(scope: ControlPlaneAuthScope | undefined): boolean {
  if (scope === undefined) return false;
  return (
    scope.tenantId !== undefined ||
    scope.allowedSessionIds !== undefined ||
    scope.canAccessSession !== undefined
  );
}

export function isSessionAuthorized(scope: ControlPlaneAuthScope | undefined, sessionId: string): boolean {
  if (!hasAuthScope(scope) || scope === undefined) return true;
  if (scope.tenantId !== undefined) {
    if (scope.tenantId.length === 0 || !sessionId.startsWith(`${scope.tenantId}:`)) {
      return false;
    }
  }
  if (scope.allowedSessionIds !== undefined) {
    const allowed =
      scope.allowedSessionIds instanceof Set
        ? scope.allowedSessionIds.has(sessionId)
        : Array.isArray(scope.allowedSessionIds)
          ? scope.allowedSessionIds.includes(sessionId)
          : false;
    if (!allowed) {
      return false;
    }
  }
  if (scope.canAccessSession !== undefined) {
    try {
      if (!scope.canAccessSession(sessionId)) {
        return false;
      }
    } catch {
      return false;
    }
  }
  return true;
}

export type ControlPlaneBodyResult =
  | { readonly ok: true; readonly value: Record<string, unknown> }
  | { readonly ok: false; readonly status: number; readonly error: string };

export interface ControlPlaneRequest {
  readonly method: string;
  readonly pathname: string;
  readonly query: Readonly<Record<string, string | undefined>>;
  readonly auth?: ControlPlaneAuthScope;
  readonly readJsonBody: () => Promise<ControlPlaneBodyResult>;
}

export interface ControlPlaneJsonResponse {
  readonly status: number;
  readonly body: unknown;
}

export interface ControlPlaneDeps {
  readonly sessionPersistence: SessionPersistence & {
    deleteSession?(id: SessionId): Promise<boolean>;
    isWriteOwned?(id: SessionId): boolean;
  };
  readonly durableHarness: Pick<DurableHarness, 'forkSession' | 'recoverSession'>;
  readonly approvals?: {
    get?: DurableToolApprovalLedger['get'];
    listPending(sessionId?: string): ReturnType<DurableToolApprovalLedger['listPending']>;
    decide: DurableToolApprovalLedger['decide'];
    cancel: DurableToolApprovalLedger['cancel'];
    purgeSession?: DurableToolApprovalLedger['purgeSession'];
  };
  readonly policy?: Pick<DurablePolicyRuntime, 'reconcileToolCall'> & {
    readonly toolReplay?: Pick<DurablePolicyRuntime['toolReplay'], 'getCallSessionId'> & {
      purgeSession?: DurablePolicyRuntime['toolReplay']['purgeSession'];
    };
  };
  readonly turns?: Pick<
    DurableTurnRunner,
    'submitTurn' | 'resumeTurn' | 'cancelTurn' | 'enqueueInput' | 'listQueue' | 'getTurnState'
  > & {
    purgeSession?: DurableTurnRunner['purgeSession'];
  };
  readonly scheduler?: Pick<DurableTaskScheduler, 'signalEvent' | 'listPending' | 'listTasks'> &
    Partial<Pick<DurableTaskScheduler, 'scheduleInterval' | 'scheduleCron' | 'cancelTask' | 'getTask'>> & {
      purgeSession?: DurableTaskScheduler['purgeSession'];
    };
  readonly subagents?: Pick<DurableSubagentCoordinator, 'spawn' | 'complete' | 'fail' | 'cancel' | 'get' | 'listByParent'> & {
    purgeSession?: DurableSubagentCoordinator['purgeSession'];
  };
  readonly entities?: DurableEntityStore;
  readonly compact?: (input: {
    readonly sessionId: SessionId;
    readonly summary: string;
    readonly startSeq?: number;
    readonly endSeq?: number;
    readonly keepRecent?: number;
  }) => Promise<CompactSessionResult>;
  readonly now?: () => number;
}

export function parseNonNegativeSafeIntParam(
  raw: string | null | undefined,
  fallback: number,
): number | undefined {
  if (raw === null || raw === undefined) return fallback;
  if (!/^[0-9]+$/.test(raw)) return undefined;
  const num = Number(raw);
  return Number.isSafeInteger(num) && num >= 0 ? num : undefined;
}

export function decodeRouteSegment(segment: string): string | undefined {
  try {
    const decoded = decodeURIComponent(segment);
    return decoded.length > 0 ? decoded : undefined;
  } catch {
    return undefined;
  }
}

function mapApprovalError(error: ToolApprovalError): ControlPlaneJsonResponse {
  switch (error.reason) {
    case 'unknown-approval':
      return { status: 404, body: { error: error.reason } };
    case 'token-mismatch':
      return { status: 403, body: { error: error.reason } };
    case 'invalid-transition':
    case 'already-consumed':
    case 'not-redeemable':
      return { status: 409, body: { error: error.reason } };
    case 'invalid-request':
    case 'ledger-at-capacity':
      return { status: 400, body: { error: error.reason } };
  }
}

/**
 * Runtime-agnostic control-plane dispatcher shared by Cloudflare Durable Object
 * and Node.js HTTP adapters.
 */
export async function dispatchControlPlaneRequest(
  deps: ControlPlaneDeps,
  req: ControlPlaneRequest,
): Promise<ControlPlaneJsonResponse> {
  const { sessionPersistence, durableHarness, approvals, policy, turns, scheduler, subagents, entities, compact } = deps;
  const now = deps.now ?? (() => Date.now());
  const segments = req.pathname.split('/').filter(Boolean);
  const method = req.method.toUpperCase();

  if (segments.length === 1 && segments[0] === 'health') {
    if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
    return { status: 200, body: { ok: true } };
  }

  if (segments.length === 1 && segments[0] === 'sessions') {
    if (method === 'GET') {
      const allSessions = await sessionPersistence.list();
      const sessions = hasAuthScope(req.auth)
        ? allSessions.filter(s => isSessionAuthorized(req.auth, s.header.id))
        : allSessions;
      return { status: 200, body: { sessions } };
    }
    if (method === 'POST') {
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const idRaw = Reflect.get(body.value, 'id');
      if (typeof idRaw !== 'string' || idRaw.length === 0) {
        return { status: 400, body: { error: 'invalid_session_id' } };
      }
      if (!isSessionAuthorized(req.auth, idRaw)) {
        return { status: 403, body: { error: 'forbidden' } };
      }
      const createdAtRaw = Reflect.get(body.value, 'createdAt');
      if (
        createdAtRaw !== undefined &&
        (typeof createdAtRaw !== 'number' || !Number.isSafeInteger(createdAtRaw) || createdAtRaw < 0)
      ) {
        return { status: 400, body: { error: 'invalid_created_at' } };
      }
      const cwdRaw = Reflect.get(body.value, 'cwd');
      if (cwdRaw !== undefined && typeof cwdRaw !== 'string') {
        return { status: 400, body: { error: 'invalid_cwd' } };
      }
      const agentPresetRaw = Reflect.get(body.value, 'agentPreset');
      if (agentPresetRaw !== undefined && typeof agentPresetRaw !== 'string') {
        return { status: 400, body: { error: 'invalid_agent_preset' } };
      }
      const createdAt = createdAtRaw ?? now();
      try {
        const handle = await sessionPersistence.create({
          version: SESSION_FORMAT_VERSION,
          id: idRaw as SessionId,
          createdAt,
          isSeeded: false,
          ...(cwdRaw !== undefined ? { cwd: cwdRaw } : {}),
          ...(agentPresetRaw !== undefined ? { agentPreset: agentPresetRaw } : {}),
        });
        await handle.close();
        return { status: 201, body: { id: idRaw, createdAt } };
      } catch (error) {
        if (error instanceof SessionAlreadyExistsError) {
          return { status: 409, body: { error: 'session_already_exists' } };
        }
        if (error instanceof TypeError || error instanceof RangeError) {
          return { status: 400, body: { error: error.message } };
        }
        throw error;
      }
    }
    return { status: 405, body: { error: 'method_not_allowed' } };
  }

  if (segments.length >= 2 && segments[0] === 'sessions') {
    const rawSessionId = decodeRouteSegment(segments[1]!);
    if (rawSessionId === undefined) {
      return { status: 400, body: { error: 'invalid_session_id' } };
    }
    if (!isSessionAuthorized(req.auth, rawSessionId)) {
      return { status: 403, body: { error: 'forbidden' } };
    }
    const sessionId = rawSessionId as SessionId;

    if (segments.length === 2) {
      if (method === 'DELETE') {
        const snapshot = await sessionPersistence.stat(sessionId);
        if (snapshot === undefined) {
          return { status: 404, body: { error: 'session_not_found' } };
        }
        if (sessionPersistence.deleteSession === undefined) {
          return { status: 501, body: { error: 'delete_session_unavailable' } };
        }
        if (
          sessionPersistence.isWriteOwned?.(sessionId) === true &&
          turns?.getTurnState?.(sessionId)?.status !== 'running'
        ) {
          return { status: 409, body: { error: 'session_busy' } };
        }
        await turns?.purgeSession?.(sessionId);
        let deleted: boolean;
        try {
          deleted = await sessionPersistence.deleteSession(sessionId);
        } catch (error) {
          if (error instanceof SessionAlreadyOwnedError) {
            return { status: 409, body: { error: 'session_busy' } };
          }
          throw error;
        }
        if (!deleted) {
          return { status: 404, body: { error: 'session_not_found' } };
        }
        await scheduler?.purgeSession?.(sessionId);
        await subagents?.purgeSession?.(sessionId);
        await approvals?.purgeSession?.(sessionId);
        await policy?.toolReplay?.purgeSession?.(sessionId);
        await entities?.purgeSession(sessionId);
        return { status: 200, body: { deleted: true, sessionId } };
      }
      if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
      const afterSeq = parseNonNegativeSafeIntParam(req.query['afterSeq'], 0);
      if (afterSeq === undefined) {
        return { status: 400, body: { error: 'invalid_after_seq' } };
      }
      const rawLimit = req.query['limit'];
      const limit = rawLimit !== undefined ? parseNonNegativeSafeIntParam(rawLimit, 0) : undefined;
      if (rawLimit !== undefined && limit === undefined) {
        return { status: 400, body: { error: 'invalid_limit' } };
      }
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const handle = await sessionPersistence.open(sessionId, 'read');
      try {
        const slice = await handle.read(afterSeq, limit);
        return { status: 200, body: { snapshot, events: slice.events } };
      } finally {
        await handle.close();
      }
    }

    if (segments.length === 3 && segments[2] === 'entity-changes') {
      if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
      if (entities === undefined) return { status: 501, body: { error: 'entities_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const afterEntitySeq = parseNonNegativeSafeIntParam(req.query['afterEntitySeq'], 0);
      if (afterEntitySeq === undefined) {
        return { status: 400, body: { error: 'invalid_after_entity_seq' } };
      }
      const rawLimit = req.query['limit'];
      const limit = rawLimit !== undefined ? parseNonNegativeSafeIntParam(rawLimit, 0) : undefined;
      if (rawLimit !== undefined && limit === undefined) {
        return { status: 400, body: { error: 'invalid_limit' } };
      }
      try {
        const page = entities.listChanges({ scope: 'session', sessionId, afterEntitySeq, limit });
        return { status: 200, body: page };
      } catch (error) {
        if (error instanceof EntityValidationError || error instanceof RangeError) {
          return { status: 400, body: { error: error.message } };
        }
        throw error;
      }
    }

    if (segments.length >= 4 && segments[2] === 'entities') {
      if (entities === undefined) return { status: 501, body: { error: 'entities_unavailable' } };
      const entityType = decodeRouteSegment(segments[3]!);
      if (entityType === undefined) return { status: 400, body: { error: 'invalid_entity_type' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }

      if (segments.length === 4) {
        if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
        const rawLimit = req.query['limit'];
        const limit = rawLimit !== undefined ? parseNonNegativeSafeIntParam(rawLimit, 0) : undefined;
        if (rawLimit !== undefined && limit === undefined) {
          return { status: 400, body: { error: 'invalid_limit' } };
        }
        const rawIndex = req.query['index'];
        const rawValue = req.query['value'];
        if ((rawIndex !== undefined) !== (rawValue !== undefined)) {
          return { status: 400, body: { error: 'invalid_index_query' } };
        }
        try {
          const list =
            rawIndex !== undefined && rawValue !== undefined
              ? entities.queryByIndexRaw({
                  scope: 'session',
                  sessionId,
                  entityType,
                  indexName: rawIndex,
                  indexValue: rawValue,
                  limit,
                })
              : entities.listRaw({ scope: 'session', sessionId, entityType, limit });
          return { status: 200, body: { entities: list } };
        } catch (error) {
          if (error instanceof EntityValidationError || error instanceof RangeError) {
            return { status: 400, body: { error: error.message } };
          }
          throw error;
        }
      }

      if (segments.length === 5) {
        const entityId = decodeRouteSegment(segments[4]!);
        if (entityId === undefined) return { status: 400, body: { error: 'invalid_entity_id' } };

        if (method === 'GET') {
          try {
            const entity = entities.getRaw({ scope: 'session', sessionId, entityType, entityId });
            if (entity === undefined) return { status: 404, body: { error: 'entity_not_found' } };
            return { status: 200, body: { entity } };
          } catch (error) {
            if (error instanceof EntityValidationError) return { status: 400, body: { error: error.message } };
            throw error;
          }
        }

        if (method === 'PUT') {
          const body = await req.readJsonBody();
          if (!body.ok) return { status: body.status, body: { error: body.error } };
          const value = Reflect.get(body.value, 'value');
          if (value === undefined) return { status: 400, body: { error: 'missing_entity_value' } };
          const expectedRevRaw = Reflect.get(body.value, 'expectedRev');
          if (
            expectedRevRaw !== undefined &&
            (typeof expectedRevRaw !== 'number' || !Number.isSafeInteger(expectedRevRaw) || expectedRevRaw < 0)
          ) {
            return { status: 400, body: { error: 'invalid_expected_rev' } };
          }
          const pluginEventRaw = Reflect.get(body.value, 'pluginEvent');
          let pluginEvent: { readonly type: string; readonly data: unknown } | undefined;
          if (pluginEventRaw !== undefined) {
            if (typeof pluginEventRaw !== 'object' || pluginEventRaw === null || Array.isArray(pluginEventRaw)) {
              return { status: 400, body: { error: 'invalid_plugin_event' } };
            }
            const evType = Reflect.get(pluginEventRaw, 'type');
            const evData = Reflect.get(pluginEventRaw, 'data');
            if (typeof evType !== 'string' || evType.length === 0 || evData === undefined) {
              return { status: 400, body: { error: 'invalid_plugin_event' } };
            }
            pluginEvent = { type: evType, data: evData };
          }
          try {
            const saved = await entities.putRaw({
              scope: 'session',
              sessionId,
              entityType,
              entityId,
              value,
              ...(expectedRevRaw !== undefined ? { expectedRev: expectedRevRaw } : {}),
              ...(pluginEvent !== undefined ? { pluginEvent } : {}),
            });
            return { status: 200, body: saved };
          } catch (error) {
            if (error instanceof EntityRevisionConflictError) {
              return {
                status: 409,
                body: { error: 'revision_conflict', expectedRev: error.expectedRev, actualRev: error.actualRev },
              };
            }
            if (error instanceof SessionAlreadyOwnedError) {
              return { status: 409, body: { error: 'session_busy' } };
            }
            if (error instanceof EntityValidationError || error instanceof RangeError) {
              return { status: 400, body: { error: error.message } };
            }
            throw error;
          }
        }

        if (method === 'DELETE') {
          const expectedRevQuery = req.query['expectedRev'];
          let expectedRev: number | undefined;
          if (expectedRevQuery !== undefined) {
            expectedRev = parseNonNegativeSafeIntParam(expectedRevQuery, 0);
            if (expectedRev === undefined) return { status: 400, body: { error: 'invalid_expected_rev' } };
          }
          try {
            const deleted = await entities.deleteRaw({
              scope: 'session',
              sessionId,
              entityType,
              entityId,
              ...(expectedRev !== undefined ? { expectedRev } : {}),
            });
            if (!deleted) return { status: 404, body: { error: 'entity_not_found' } };
            return { status: 200, body: { deleted: true, entityType, entityId } };
          } catch (error) {
            if (error instanceof EntityRevisionConflictError) {
              return {
                status: 409,
                body: { error: 'revision_conflict', expectedRev: error.expectedRev, actualRev: error.actualRev },
              };
            }
            if (error instanceof SessionAlreadyOwnedError) {
              return { status: 409, body: { error: 'session_busy' } };
            }
            if (error instanceof EntityValidationError || error instanceof RangeError) {
              return { status: 400, body: { error: error.message } };
            }
            throw error;
          }
        }
        return { status: 405, body: { error: 'method_not_allowed' } };
      }
    }

    if (segments.length === 3 && segments[2] === 'fork') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const newSessionIdRaw = Reflect.get(body.value, 'newSessionId');
      if (typeof newSessionIdRaw !== 'string' || newSessionIdRaw.length === 0) {
        return { status: 400, body: { error: 'invalid_new_session_id' } };
      }
      if (!isSessionAuthorized(req.auth, newSessionIdRaw)) {
        return { status: 403, body: { error: 'forbidden' } };
      }
      const atSeqRaw = Reflect.get(body.value, 'atSeq');
      if (atSeqRaw !== undefined && (typeof atSeqRaw !== 'number' || !Number.isSafeInteger(atSeqRaw) || atSeqRaw < 0)) {
        return { status: 400, body: { error: 'invalid_at_seq' } };
      }
      const originRaw = Reflect.get(body.value, 'origin');
      if (originRaw !== undefined && originRaw !== 'subagent' && originRaw !== 'side' && originRaw !== 'rewind') {
        return { status: 400, body: { error: 'invalid_origin' } };
      }
      try {
        const forked = await durableHarness.forkSession({
          sourceSessionId: sessionId,
          newSessionId: newSessionIdRaw as SessionId,
          ...(atSeqRaw !== undefined ? { atSeq: atSeqRaw } : {}),
          ...(originRaw !== undefined ? { origin: originRaw } : {}),
        });
        try {
          return {
            status: 201,
            body: {
              newSessionId: newSessionIdRaw,
              inheritedEventCount: forked.inheritedEventCount,
              repairedToolCalls: forked.repairedToolCalls,
            },
          };
        } finally {
          await forked.handle.close();
        }
      } catch (error) {
        if (error instanceof SessionPersistenceNotFoundError) {
          return { status: 404, body: { error: 'session_not_found' } };
        }
        if (error instanceof SessionAlreadyExistsError) {
          return { status: 409, body: { error: 'session_already_exists' } };
        }
        if (error instanceof TypeError || error instanceof RangeError) {
          return { status: 400, body: { error: error.message } };
        }
        throw error;
      }
    }

    if (segments.length === 3 && segments[2] === 'recover') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      try {
        const recovered = await durableHarness.recoverSession(sessionId);
        try {
          await recovered.applyRepair();
          return {
            status: 200,
            body: {
              sessionId,
              interruptedToolCalls: recovered.interruptedToolCalls,
              repaired: recovered.repairClosers.length > 0,
            },
          };
        } finally {
          await recovered.handle.close();
        }
      } catch (error) {
        if (error instanceof SessionPersistenceNotFoundError) {
          return { status: 404, body: { error: 'session_not_found' } };
        }
        if (error instanceof SessionAlreadyOwnedError) {
          return { status: 409, body: { error: 'session_already_owned' } };
        }
        throw error;
      }
    }

    if (segments.length === 3 && segments[2] === 'turn') {
      if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
      if (turns === undefined) return { status: 501, body: { error: 'turns_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      return { status: 200, body: { turn: turns.getTurnState(sessionId) ?? null } };
    }

    if (segments.length === 3 && segments[2] === 'turns') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      if (turns === undefined) return { status: 501, body: { error: 'turns_unavailable' } };
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const requestIdRaw = Reflect.get(body.value, 'requestId');
      const promptRaw = Reflect.get(body.value, 'prompt');
      const fingerprintRaw = Reflect.get(body.value, 'fingerprint');
      if (typeof requestIdRaw !== 'string' || requestIdRaw.length === 0) {
        return { status: 400, body: { error: 'invalid_request_id' } };
      }
      if (typeof promptRaw !== 'string' || promptRaw.length === 0) {
        return { status: 400, body: { error: 'invalid_prompt' } };
      }
      if (fingerprintRaw !== undefined && typeof fingerprintRaw !== 'string') {
        return { status: 400, body: { error: 'invalid_fingerprint' } };
      }
      try {
        const outcome = await turns.submitTurn({
          sessionId,
          requestId: requestIdRaw,
          prompt: promptRaw,
          ...(fingerprintRaw !== undefined ? { fingerprint: fingerprintRaw } : {}),
        });
        if (outcome.status === 'duplicate') {
          if (outcome.duplicate.kind === 'conflict') {
            return { status: 409, body: { outcome } };
          }
          return { status: 200, body: { outcome } };
        }
        const status = outcome.status === 'completed' ? 200 : 202;
        return { status, body: { outcome } };
      } catch (error) {
        if (error instanceof SessionPersistenceNotFoundError) {
          return { status: 404, body: { error: 'session_not_found' } };
        }
        if (error instanceof TurnAlreadyActiveError) {
          return { status: 409, body: { error: 'turn_already_active' } };
        }
        if (error instanceof SessionAlreadyOwnedError) {
          return { status: 409, body: { error: 'session_already_owned' } };
        }
        throw error;
      }
    }

    if (segments.length === 4 && segments[2] === 'turns' && segments[3] === 'resume') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      if (turns === undefined) return { status: 501, body: { error: 'turns_unavailable' } };
      try {
        const outcome = await turns.resumeTurn(sessionId);
        const status = outcome.status === 'completed' ? 200 : 202;
        return { status, body: { outcome } };
      } catch (error) {
        if (error instanceof NoResumableTurnError) {
          return { status: 404, body: { error: 'no_resumable_turn' } };
        }
        if (error instanceof TurnAlreadyActiveError) {
          return { status: 409, body: { error: 'turn_already_active' } };
        }
        if (error instanceof SessionAlreadyOwnedError) {
          return { status: 409, body: { error: 'session_already_owned' } };
        }
        throw error;
      }
    }

    if (segments.length === 4 && segments[2] === 'turns' && segments[3] === 'cancel') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      if (turns === undefined) return { status: 501, body: { error: 'turns_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const reasonRaw = Reflect.get(body.value, 'reason');
      if (reasonRaw !== undefined && typeof reasonRaw !== 'string') {
        return { status: 400, body: { error: 'invalid_reason' } };
      }
      const res = await turns.cancelTurn(sessionId, reasonRaw);
      return { status: 200, body: res };
    }

    if (segments.length === 3 && segments[2] === 'queue') {
      if (turns === undefined) return { status: 501, body: { error: 'turns_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      if (method === 'GET') {
        return { status: 200, body: { queue: turns.listQueue(sessionId) } };
      }
      if (method === 'POST') {
        const body = await req.readJsonBody();
        if (!body.ok) return { status: body.status, body: { error: body.error } };
        const requestIdRaw = Reflect.get(body.value, 'requestId');
        const promptRaw = Reflect.get(body.value, 'prompt');
        const modeRaw = Reflect.get(body.value, 'mode');
        if (typeof requestIdRaw !== 'string' || requestIdRaw.length === 0) {
          return { status: 400, body: { error: 'invalid_request_id' } };
        }
        if (typeof promptRaw !== 'string' || promptRaw.length === 0) {
          return { status: 400, body: { error: 'invalid_prompt' } };
        }
        if (modeRaw !== undefined && modeRaw !== 'follow_up' && modeRaw !== 'steer') {
          return { status: 400, body: { error: 'invalid_mode' } };
        }
        try {
          const item = await turns.enqueueInput({
            sessionId,
            requestId: requestIdRaw,
            prompt: promptRaw,
            ...(modeRaw !== undefined ? { mode: modeRaw } : {}),
          });
          return { status: 201, body: { item } };
        } catch (error) {
          if (error instanceof RangeError) {
            return { status: 409, body: { error: error.message } };
          }
          throw error;
        }
      }
      return { status: 405, body: { error: 'method_not_allowed' } };
    }

    if (segments.length === 4 && segments[2] === 'events' && segments[3] === 'signal') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      if (scheduler === undefined) return { status: 501, body: { error: 'scheduler_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const eventKeyRaw = Reflect.get(body.value, 'eventKey');
      if (typeof eventKeyRaw !== 'string' || eventKeyRaw.length === 0) {
        return { status: 400, body: { error: 'invalid_event_key' } };
      }
      const payloadRaw = Reflect.get(body.value, 'payload');
      const tasks = await scheduler.signalEvent(sessionId, eventKeyRaw, payloadRaw);
      return { status: 200, body: { resolvedCount: tasks.length, tasks } };
    }

    if (segments.length === 3 && segments[2] === 'tasks') {
      if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
      if (scheduler === undefined) return { status: 501, body: { error: 'scheduler_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      return { status: 200, body: { tasks: scheduler.listTasks(sessionId) } };
    }

    if (segments.length === 3 && segments[2] === 'schedules') {
      if (scheduler === undefined) return { status: 501, body: { error: 'scheduler_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      if (method === 'GET') {
        const schedules = scheduler.listTasks(sessionId).filter(t => t.kind === 'interval' || t.kind === 'cron');
        return { status: 200, body: { schedules } };
      }
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const kind = Reflect.get(body.value, 'kind');
      const keyRaw = Reflect.get(body.value, 'key');
      const maxRunsRaw = Reflect.get(body.value, 'maxRuns');
      const payloadRaw = Reflect.get(body.value, 'payload');
      if (keyRaw !== undefined && typeof keyRaw !== 'string') {
        return { status: 400, body: { error: 'invalid_schedule_key' } };
      }
      if (maxRunsRaw !== undefined && (typeof maxRunsRaw !== 'number' || !Number.isSafeInteger(maxRunsRaw) || maxRunsRaw < 1)) {
        return { status: 400, body: { error: 'invalid_max_runs' } };
      }
      try {
        if (kind === 'interval') {
          if (scheduler.scheduleInterval === undefined) {
            return { status: 501, body: { error: 'interval_schedule_unavailable' } };
          }
          const intervalMsRaw = Reflect.get(body.value, 'intervalMs');
          const startAtRaw = Reflect.get(body.value, 'startAt');
          const catchUpRaw = Reflect.get(body.value, 'catchUpPolicy');
          if (typeof intervalMsRaw !== 'number' || !Number.isSafeInteger(intervalMsRaw) || intervalMsRaw < 1) {
            return { status: 400, body: { error: 'invalid_interval_ms' } };
          }
          if (startAtRaw !== undefined && (typeof startAtRaw !== 'number' || !Number.isSafeInteger(startAtRaw) || startAtRaw < 0)) {
            return { status: 400, body: { error: 'invalid_start_at' } };
          }
          if (catchUpRaw !== undefined && catchUpRaw !== 'skip' && catchUpRaw !== 'single') {
            return { status: 400, body: { error: 'invalid_catch_up_policy' } };
          }
          const task = await scheduler.scheduleInterval(sessionId, {
            ...(keyRaw !== undefined ? { key: keyRaw } : {}),
            intervalMs: intervalMsRaw,
            ...(startAtRaw !== undefined ? { startAt: startAtRaw } : {}),
            ...(maxRunsRaw !== undefined ? { maxRuns: maxRunsRaw } : {}),
            ...(payloadRaw !== undefined ? { payload: payloadRaw } : {}),
            ...(catchUpRaw !== undefined ? { catchUpPolicy: catchUpRaw } : {}),
          });
          return { status: 201, body: { task } };
        }
        if (kind === 'cron') {
          if (scheduler.scheduleCron === undefined) {
            return { status: 501, body: { error: 'cron_schedule_unavailable' } };
          }
          const cronRaw = Reflect.get(body.value, 'cron');
          if (typeof cronRaw !== 'string' || cronRaw.trim().length === 0) {
            return { status: 400, body: { error: 'invalid_cron' } };
          }
          const task = await scheduler.scheduleCron(sessionId, {
            ...(keyRaw !== undefined ? { key: keyRaw } : {}),
            cron: cronRaw,
            ...(maxRunsRaw !== undefined ? { maxRuns: maxRunsRaw } : {}),
            ...(payloadRaw !== undefined ? { payload: payloadRaw } : {}),
          });
          return { status: 201, body: { task } };
        }
        return { status: 400, body: { error: 'invalid_schedule_kind' } };
      } catch (error) {
        if (error instanceof TypeError || error instanceof RangeError) {
          return { status: 400, body: { error: error.message } };
        }
        throw error;
      }
    }

    if (segments.length === 4 && segments[2] === 'schedules') {
      if (method !== 'DELETE') return { status: 405, body: { error: 'method_not_allowed' } };
      if (scheduler === undefined || scheduler.cancelTask === undefined) {
        return { status: 501, body: { error: 'scheduler_unavailable' } };
      }
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const taskId = decodeRouteSegment(segments[3]!);
      if (taskId === undefined) return { status: 400, body: { error: 'invalid_task_id' } };
      const existing = scheduler.getTask?.(taskId);
      if (existing === undefined || existing.sessionId !== sessionId || (existing.kind !== 'interval' && existing.kind !== 'cron')) {
        return { status: 404, body: { error: 'schedule_not_found' } };
      }
      const cancelled = await scheduler.cancelTask(taskId);
      return { status: 200, body: { cancelled, taskId } };
    }

    if (segments.length === 3 && segments[2] === 'introspect') {
      if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const pendingApprovals =
        approvals?.listPending(sessionId).map(grant => ({
          id: grant.id,
          request: grant.request,
          status: grant.status,
          createdAt: grant.createdAt,
          expiresAt: grant.expiresAt,
        })) ?? [];
      return {
        status: 200,
        body: {
          session: snapshot,
          turn: turns?.getTurnState(sessionId) ?? null,
          queue: turns?.listQueue(sessionId) ?? [],
          pendingApprovals,
          pendingTasks: scheduler?.listPending(sessionId) ?? [],
          subagents: subagents?.listByParent(sessionId) ?? [],
        },
      };
    }

    if (segments.length === 3 && segments[2] === 'compact') {
      if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
      if (compact === undefined) return { status: 501, body: { error: 'compaction_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      const body = await req.readJsonBody();
      if (!body.ok) return { status: body.status, body: { error: body.error } };
      const summaryRaw = Reflect.get(body.value, 'summary');
      if (typeof summaryRaw !== 'string' || summaryRaw.trim().length === 0) {
        return { status: 400, body: { error: 'invalid_summary' } };
      }
      const startSeqRaw = Reflect.get(body.value, 'startSeq');
      const endSeqRaw = Reflect.get(body.value, 'endSeq');
      const keepRecentRaw = Reflect.get(body.value, 'keepRecent');
      if (
        startSeqRaw !== undefined &&
        (typeof startSeqRaw !== 'number' || !Number.isSafeInteger(startSeqRaw) || startSeqRaw < 0)
      ) {
        return { status: 400, body: { error: 'invalid_start_seq' } };
      }
      if (
        endSeqRaw !== undefined &&
        (typeof endSeqRaw !== 'number' || !Number.isSafeInteger(endSeqRaw) || endSeqRaw < 0)
      ) {
        return { status: 400, body: { error: 'invalid_end_seq' } };
      }
      if (
        keepRecentRaw !== undefined &&
        (typeof keepRecentRaw !== 'number' || !Number.isSafeInteger(keepRecentRaw) || keepRecentRaw < 0)
      ) {
        return { status: 400, body: { error: 'invalid_keep_recent' } };
      }
      try {
        const compaction = await compact({
          sessionId,
          summary: summaryRaw,
          ...(startSeqRaw !== undefined ? { startSeq: startSeqRaw } : {}),
          ...(endSeqRaw !== undefined ? { endSeq: endSeqRaw } : {}),
          ...(keepRecentRaw !== undefined ? { keepRecent: keepRecentRaw } : {}),
        });
        return { status: 200, body: { compaction } };
      } catch (error) {
        if (error instanceof SessionPersistenceNotFoundError) {
          return { status: 404, body: { error: 'session_not_found' } };
        }
        if (error instanceof SessionAlreadyOwnedError) {
          return { status: 409, body: { error: 'session_already_owned' } };
        }
        if (error instanceof RangeError || error instanceof TypeError) {
          return { status: 400, body: { error: error.message } };
        }
        throw error;
      }
    }

    if (segments.length === 3 && segments[2] === 'subagents') {
      if (subagents === undefined) return { status: 501, body: { error: 'subagents_unavailable' } };
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return { status: 404, body: { error: 'session_not_found' } };
      }
      if (method === 'GET') {
        return { status: 200, body: { subagents: subagents.listByParent(sessionId) } };
      }
      if (method === 'POST') {
        const body = await req.readJsonBody();
        if (!body.ok) return { status: body.status, body: { error: body.error } };
        const subagentKeyRaw = Reflect.get(body.value, 'subagentKey');
        const promptRaw = Reflect.get(body.value, 'prompt');
        const childSessionIdRaw = Reflect.get(body.value, 'childSessionId');
        const atSeqRaw = Reflect.get(body.value, 'atSeq');
        const waitTimeoutMsRaw = Reflect.get(body.value, 'waitTimeoutMs');
        const registerWaitRaw = Reflect.get(body.value, 'registerWait');
        const autoRunRaw = Reflect.get(body.value, 'autoRun');
        if (typeof subagentKeyRaw !== 'string' || subagentKeyRaw.length === 0) {
          return { status: 400, body: { error: 'invalid_subagent_key' } };
        }
        if (typeof promptRaw !== 'string' || promptRaw.length === 0) {
          return { status: 400, body: { error: 'invalid_prompt' } };
        }
        if (childSessionIdRaw !== undefined && (typeof childSessionIdRaw !== 'string' || childSessionIdRaw.length === 0)) {
          return { status: 400, body: { error: 'invalid_child_session_id' } };
        }
        if (childSessionIdRaw !== undefined && !isSessionAuthorized(req.auth, childSessionIdRaw)) {
          return { status: 403, body: { error: 'forbidden' } };
        }
        if (atSeqRaw !== undefined && (typeof atSeqRaw !== 'number' || !Number.isSafeInteger(atSeqRaw) || atSeqRaw < 0)) {
          return { status: 400, body: { error: 'invalid_at_seq' } };
        }
        if (
          waitTimeoutMsRaw !== undefined &&
          (typeof waitTimeoutMsRaw !== 'number' || !Number.isSafeInteger(waitTimeoutMsRaw) || waitTimeoutMsRaw < 0)
        ) {
          return { status: 400, body: { error: 'invalid_wait_timeout_ms' } };
        }
        if (registerWaitRaw !== undefined && typeof registerWaitRaw !== 'boolean') {
          return { status: 400, body: { error: 'invalid_register_wait' } };
        }
        if (autoRunRaw !== undefined && typeof autoRunRaw !== 'boolean') {
          return { status: 400, body: { error: 'invalid_auto_run' } };
        }
        try {
          const spawned = await subagents.spawn({
            parentSessionId: sessionId,
            subagentKey: subagentKeyRaw,
            prompt: promptRaw,
            ...(childSessionIdRaw !== undefined ? { childSessionId: childSessionIdRaw as SessionId } : {}),
            ...(atSeqRaw !== undefined ? { atSeq: atSeqRaw } : {}),
            ...(waitTimeoutMsRaw !== undefined ? { waitTimeoutMs: waitTimeoutMsRaw } : {}),
            ...(registerWaitRaw !== undefined ? { registerWait: registerWaitRaw } : {}),
            ...(autoRunRaw !== undefined ? { autoRun: autoRunRaw } : {}),
          });
          return {
            status: spawned.reused ? 200 : 201,
            body: {
              subagent: spawned.record,
              reused: spawned.reused,
              ...(spawned.waitTaskId !== undefined ? { waitTaskId: spawned.waitTaskId } : {}),
              ...(spawned.autoStarted !== undefined ? { autoStarted: spawned.autoStarted } : {}),
            },
          };
        } catch (error) {
          if (error instanceof SessionPersistenceNotFoundError) {
            return { status: 404, body: { error: 'session_not_found' } };
          }
          if (error instanceof SessionAlreadyExistsError) {
            return { status: 409, body: { error: 'session_already_exists' } };
          }
          if (error instanceof TypeError || error instanceof RangeError) {
            return { status: 400, body: { error: error.message } };
          }
          throw error;
        }
      }
      return { status: 405, body: { error: 'method_not_allowed' } };
    }
  }

  if (segments.length === 3 && segments[0] === 'subagents' && (segments[2] === 'complete' || segments[2] === 'fail')) {
    if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
    if (subagents === undefined) return { status: 501, body: { error: 'subagents_unavailable' } };
    const subagentId = decodeRouteSegment(segments[1]!);
    if (subagentId === undefined) return { status: 400, body: { error: 'invalid_subagent_id' } };
    if (hasAuthScope(req.auth)) {
      const existing = subagents.get(subagentId);
      if (
        existing === undefined ||
        !isSessionAuthorized(req.auth, existing.parentSessionId) ||
        !isSessionAuthorized(req.auth, existing.childSessionId)
      ) {
        return { status: 403, body: { error: 'forbidden' } };
      }
    }
    const body = await req.readJsonBody();
    if (!body.ok) return { status: body.status, body: { error: body.error } };
    try {
      if (segments[2] === 'complete') {
        const resultRaw = Reflect.get(body.value, 'result');
        const updated = await subagents.complete(subagentId, resultRaw);
        return { status: 200, body: { subagent: updated } };
      }
      const errorRaw = Reflect.get(body.value, 'error');
      if (typeof errorRaw !== 'string' || errorRaw.length === 0) {
        return { status: 400, body: { error: 'invalid_error' } };
      }
      const updated = await subagents.fail(subagentId, errorRaw);
      return { status: 200, body: { subagent: updated } };
    } catch (error) {
      if (error instanceof RangeError) {
        const status = subagents.get(subagentId) === undefined ? 404 : 409;
        return { status, body: { error: error.message } };
      }
      throw error;
    }
  }

  if (segments.length === 1 && segments[0] === 'entity-changes') {
    if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
    if (entities === undefined) return { status: 501, body: { error: 'entities_unavailable' } };
    if (hasAuthScope(req.auth) && req.auth?.tenantId === undefined) {
      return { status: 403, body: { error: 'forbidden' } };
    }
    const tenantId = req.auth?.tenantId;
    const afterEntitySeq = parseNonNegativeSafeIntParam(req.query['afterEntitySeq'], 0);
    if (afterEntitySeq === undefined) {
      return { status: 400, body: { error: 'invalid_after_entity_seq' } };
    }
    const rawLimit = req.query['limit'];
    const limit = rawLimit !== undefined ? parseNonNegativeSafeIntParam(rawLimit, 0) : undefined;
    if (rawLimit !== undefined && limit === undefined) {
      return { status: 400, body: { error: 'invalid_limit' } };
    }
    try {
      const page = entities.listChanges({ scope: 'global', tenantId, afterEntitySeq, limit });
      return { status: 200, body: page };
    } catch (error) {
      if (error instanceof EntityValidationError || error instanceof RangeError) {
        return { status: 400, body: { error: error.message } };
      }
      throw error;
    }
  }

  if (segments.length >= 2 && segments[0] === 'entities') {
    if (entities === undefined) return { status: 501, body: { error: 'entities_unavailable' } };
    if (hasAuthScope(req.auth) && req.auth?.tenantId === undefined) {
      return { status: 403, body: { error: 'forbidden' } };
    }
    const tenantId = req.auth?.tenantId;
    const entityType = decodeRouteSegment(segments[1]!);
    if (entityType === undefined) return { status: 400, body: { error: 'invalid_entity_type' } };

    if (segments.length === 2) {
      if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
      const rawLimit = req.query['limit'];
      const limit = rawLimit !== undefined ? parseNonNegativeSafeIntParam(rawLimit, 0) : undefined;
      if (rawLimit !== undefined && limit === undefined) {
        return { status: 400, body: { error: 'invalid_limit' } };
      }
      const rawIndex = req.query['index'];
      const rawValue = req.query['value'];
      if ((rawIndex !== undefined) !== (rawValue !== undefined)) {
        return { status: 400, body: { error: 'invalid_index_query' } };
      }
      try {
        const list =
          rawIndex !== undefined && rawValue !== undefined
            ? entities.queryByIndexRaw({
                scope: 'global',
                tenantId,
                entityType,
                indexName: rawIndex,
                indexValue: rawValue,
                limit,
              })
            : entities.listRaw({ scope: 'global', tenantId, entityType, limit });
        return { status: 200, body: { entities: list } };
      } catch (error) {
        if (error instanceof EntityValidationError || error instanceof RangeError) {
          return { status: 400, body: { error: error.message } };
        }
        throw error;
      }
    }

    if (segments.length === 3) {
      const entityId = decodeRouteSegment(segments[2]!);
      if (entityId === undefined) return { status: 400, body: { error: 'invalid_entity_id' } };

      if (method === 'GET') {
        try {
          const entity = entities.getRaw({ scope: 'global', tenantId, entityType, entityId });
          if (entity === undefined) return { status: 404, body: { error: 'entity_not_found' } };
          return { status: 200, body: { entity } };
        } catch (error) {
          if (error instanceof EntityValidationError) return { status: 400, body: { error: error.message } };
          throw error;
        }
      }

      if (method === 'PUT') {
        const body = await req.readJsonBody();
        if (!body.ok) return { status: body.status, body: { error: body.error } };
        if (Reflect.get(body.value, 'pluginEvent') !== undefined) {
          return { status: 400, body: { error: 'plugin_event_requires_session' } };
        }
        const value = Reflect.get(body.value, 'value');
        if (value === undefined) return { status: 400, body: { error: 'missing_entity_value' } };
        const expectedRevRaw = Reflect.get(body.value, 'expectedRev');
        if (
          expectedRevRaw !== undefined &&
          (typeof expectedRevRaw !== 'number' || !Number.isSafeInteger(expectedRevRaw) || expectedRevRaw < 0)
        ) {
          return { status: 400, body: { error: 'invalid_expected_rev' } };
        }
        try {
          const saved = await entities.putRaw({
            scope: 'global',
            tenantId,
            entityType,
            entityId,
            value,
            ...(expectedRevRaw !== undefined ? { expectedRev: expectedRevRaw } : {}),
          });
          return { status: 200, body: saved };
        } catch (error) {
          if (error instanceof EntityRevisionConflictError) {
            return {
              status: 409,
              body: { error: 'revision_conflict', expectedRev: error.expectedRev, actualRev: error.actualRev },
            };
          }
          if (error instanceof EntityValidationError || error instanceof RangeError) {
            return { status: 400, body: { error: error.message } };
          }
          throw error;
        }
      }

      if (method === 'DELETE') {
        const expectedRevQuery = req.query['expectedRev'];
        let expectedRev: number | undefined;
        if (expectedRevQuery !== undefined) {
          expectedRev = parseNonNegativeSafeIntParam(expectedRevQuery, 0);
          if (expectedRev === undefined) return { status: 400, body: { error: 'invalid_expected_rev' } };
        }
        try {
          const deleted = await entities.deleteRaw({
            scope: 'global',
            tenantId,
            entityType,
            entityId,
            ...(expectedRev !== undefined ? { expectedRev } : {}),
          });
          if (!deleted) return { status: 404, body: { error: 'entity_not_found' } };
          return { status: 200, body: { deleted: true, entityType, entityId } };
        } catch (error) {
          if (error instanceof EntityRevisionConflictError) {
            return {
              status: 409,
              body: { error: 'revision_conflict', expectedRev: error.expectedRev, actualRev: error.actualRev },
            };
          }
          if (error instanceof EntityValidationError || error instanceof RangeError) {
            return { status: 400, body: { error: error.message } };
          }
          throw error;
        }
      }
      return { status: 405, body: { error: 'method_not_allowed' } };
    }
  }

  if (segments.length === 2 && segments[0] === 'approvals' && segments[1] === 'pending') {
    if (method !== 'GET') return { status: 405, body: { error: 'method_not_allowed' } };
    if (approvals === undefined) return { status: 501, body: { error: 'approvals_unavailable' } };
    const allPending = approvals.listPending();
    const scopedPending = hasAuthScope(req.auth)
      ? allPending.filter(
          grant => grant.request.sessionId !== undefined && isSessionAuthorized(req.auth, grant.request.sessionId),
        )
      : allPending;
    const pending = scopedPending.map(grant => ({
      id: grant.id,
      request: grant.request,
      status: grant.status,
      createdAt: grant.createdAt,
      expiresAt: grant.expiresAt,
    }));
    return { status: 200, body: { pending } };
  }

  if (segments.length === 3 && segments[0] === 'approvals' && (segments[2] === 'decide' || segments[2] === 'cancel')) {
    if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
    if (approvals === undefined) return { status: 501, body: { error: 'approvals_unavailable' } };
    const approvalId = decodeRouteSegment(segments[1]!);
    if (approvalId === undefined) return { status: 400, body: { error: 'invalid_approval_id' } };
    if (hasAuthScope(req.auth)) {
      const grant = approvals.get?.(approvalId);
      if (
        grant === undefined ||
        grant.request.sessionId === undefined ||
        !isSessionAuthorized(req.auth, grant.request.sessionId)
      ) {
        return { status: 403, body: { error: 'forbidden' } };
      }
    }

    const body = await req.readJsonBody();
    if (!body.ok) return { status: body.status, body: { error: body.error } };
    const tokenRaw = Reflect.get(body.value, 'token');
    if (typeof tokenRaw !== 'string' || tokenRaw.length === 0) {
      return { status: 400, body: { error: 'invalid_token' } };
    }

    if (segments[2] === 'decide') {
      const decisionRaw = Reflect.get(body.value, 'decision');
      if (decisionRaw !== 'approve' && decisionRaw !== 'deny') {
        return { status: 400, body: { error: 'invalid_decision' } };
      }
      try {
        const updated = await approvals.decide(approvalId, tokenRaw, decisionRaw);
        return { status: 200, body: { id: updated.id, status: updated.status } };
      } catch (error) {
        if (error instanceof ToolApprovalError) return mapApprovalError(error);
        throw error;
      }
    }

    try {
      const updated = await approvals.cancel(approvalId, tokenRaw);
      return { status: 200, body: { id: updated.id, status: updated.status } };
    } catch (error) {
      if (error instanceof ToolApprovalError) return mapApprovalError(error);
      throw error;
    }
  }

  if (segments.length === 2 && segments[0] === 'policy' && segments[1] === 'reconcile') {
    if (method !== 'POST') return { status: 405, body: { error: 'method_not_allowed' } };
    if (policy === undefined) return { status: 501, body: { error: 'policy_unavailable' } };
    const body = await req.readJsonBody();
    if (!body.ok) return { status: body.status, body: { error: body.error } };

    const callIdRaw = Reflect.get(body.value, 'callId');
    const kindRaw = Reflect.get(body.value, 'kind');
    const operationIdRaw = Reflect.get(body.value, 'operationId');
    if (
      typeof callIdRaw !== 'string' ||
      callIdRaw.length === 0 ||
      typeof kindRaw !== 'string' ||
      kindRaw.length === 0 ||
      typeof operationIdRaw !== 'string' ||
      operationIdRaw.length === 0
    ) {
      return { status: 400, body: { error: 'invalid_reconcile_payload' } };
    }
    if (hasAuthScope(req.auth)) {
      const ownerSessionId = policy.toolReplay?.getCallSessionId(callIdRaw);
      if (ownerSessionId === undefined || !isSessionAuthorized(req.auth, ownerSessionId)) {
        return { status: 403, body: { error: 'forbidden' } };
      }
    }
    const contextRaw = Reflect.get(body.value, 'context');
    try {
      const result = await policy.reconcileToolCall(callIdRaw, kindRaw, operationIdRaw, contextRaw);
      return { status: 200, body: { result } };
    } catch (error) {
      if (error instanceof UnknownToolCallError) {
        return { status: 404, body: { error: 'unknown_tool_call' } };
      }
      throw error;
    }
  }

  return { status: 404, body: { error: 'not_found' } };
}
