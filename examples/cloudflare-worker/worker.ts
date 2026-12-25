import { DurableObject } from 'cloudflare:workers';
import {
  createDshDurableObjectController,
  createDshDurableWorkerRouter,
  type ControlPlaneAuthResult,
  type DurableObjectNamespaceLike,
} from '../../packages/dsh-durable/dist/cloudflare.js';

export interface WorkerEnv {
  readonly DSH_DURABLE: DurableObjectNamespaceLike;
  readonly DSH_DURABLE_AUTH_TOKEN?: string;
}

function authorizeRequest(request: Request, expectedToken: string | undefined): ControlPlaneAuthResult {
  if (expectedToken === undefined || expectedToken.length === 0) {
    return { ok: false, status: 503, error: 'auth_unconfigured' };
  }
  const url = new URL(request.url);
  const bearer = request.headers.get('authorization');
  const qsToken = url.searchParams.get('token');
  if (bearer !== `Bearer ${expectedToken}` && qsToken !== expectedToken) {
    return { ok: false, status: 401, error: 'unauthorized' };
  }
  const tenantId = request.headers.get('x-dsh-tenant-id') ?? url.searchParams.get('tenantId') ?? undefined;
  return tenantId !== undefined && tenantId.length > 0 ? { ok: true, tenantId } : { ok: true };
}

export class AgentDurableObject extends DurableObject {
  private readonly controller: ReturnType<typeof createDshDurableObjectController>;

  constructor(ctx: DurableObjectState, env: WorkerEnv) {
    super(ctx, env);
    this.controller = createDshDurableObjectController({
      state: ctx as never,
      storage: ctx.storage as never,
      authorize: request => authorizeRequest(request, env.DSH_DURABLE_AUTH_TOKEN),
      turns: {
        model: {
          async generateStep({ onDelta }) {
            onDelta?.({ channel: 'text', delta: 'Hello from Cloudflare DO!' });
            return { text: 'Hello from Cloudflare DO!' };
          },
        },
        tools: {
          async execute({ name }) {
            return {
              isError: false,
              value: { ok: true, tool: name },
              content: [{ type: 'text', text: `Executed ${name}` }],
            };
          },
        },
      },
    });
  }

  fetch(request: Request): Promise<Response> {
    return this.controller.fetch(request);
  }

  webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    return this.controller.webSocketMessage(ws as never, message);
  }

  webSocketClose(ws: WebSocket): Promise<void> {
    return this.controller.webSocketClose(ws as never);
  }

  alarm(): Promise<void> {
    return this.controller.alarm();
  }
}

export default {
  fetch(request: Request, env: WorkerEnv): Promise<Response> {
    const router = createDshDurableWorkerRouter({
      namespace: env.DSH_DURABLE,
      // Shard by tenant/user so all sessions, subagents, and entities of a tenant share one SQLite ACID domain.
      shardStrategy: 'tenant',
      defaultShardKey: 'tenant:default',
      authorize: req => authorizeRequest(req, env.DSH_DURABLE_AUTH_TOKEN),
    });
    return router(request);
  },
};
