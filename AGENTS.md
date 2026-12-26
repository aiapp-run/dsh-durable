> **架构宪法（最高约束 / Architecture Constitution）**：动手改代码或拆任务前，必读 `../aiapp-specs/ARCHITECTURE-CONSTITUTION.md`（中文：`../aiapp-specs/zh-CN/ARCHITECTURE-CONSTITUTION.md`，在线：https://github.com/aiapp-run/aiapp-specs/blob/main/ARCHITECTURE-CONSTITUTION.md）。
> 任何实现不得违反其中的插件交付、DSH 双向兼容、共享后端边界与测试卫生棘轮。

# Engineering Principles & Standards (`dsh-durable`)

## Core Engineering Principles

1. **Prove It Works**: Verify every output against real execution (`pnpm check:all` with real `node:sqlite`, zero SQL mocks). Proxies do not count.
2. **Fix Root Causes**: Trace faults to the first wrong decision; never ship speculative patches or swallowed errors.
3. **Subtract Before You Add**: Delete dead code and redundant wrappers; migrate callers and delete legacy APIs in the same wave.
4. **Type-System & Boundary Discipline**:
   - External data (JSON, SQL rows, HTTP/RPC payloads, config) is `unknown` until parsed once at the boundary into a named domain type.
   - Zero `as any`, zero `as unknown as`, zero `@ts-ignore`, zero `@ts-expect-error`.
   - Zero `Number.isInteger(` (use `Number.isSafeInteger(`).
   - Zero bare `JSON.parse(` outside `payload-scan.ts`; zero unbounded `.text()` / `.json()` outside `payload-scan.ts`.
   - Zero non-fatal `new TextDecoder()` (always pass `'utf-8', { fatal: true, ignoreBOM: true }`).
5. **Model the Domain & Minimize Reader Load**: Prefer explicit state machines and lookup tables over scattered booleans.
6. **Test Behavior, Not Implementation**: Assert observable outputs, errors, and persisted state across reopen/restart boundaries.
7. **Sequence Verifiable Units & Idempotency**: Design storage, lifecycle, and tool-replay steps to converge idempotently across crashes or restarts.
8. **Encode Lessons in Structure**: Enforce invariants in TypeScript types and `scripts/check-boundaries.mjs` before relying on docs.

## Package & Runtime Boundaries

- `packages/dsh-durable-core/src/**` MUST remain 100% runtime-agnostic:
  - **ZERO** `cloudflare:*` or `@cloudflare/*` imports.
  - **ZERO** `node:*` imports or `Buffer` usage.
  - **ZERO** `window`, `document`, or `navigator` DOM/browser globals.
- `packages/dsh-durable-core` MUST stay 100% compatible with official `@deepseek-ai/dsh@0.4.0-alpha.2` (`@deepseek-ai/cordis`, `@deepseek-ai/dsh-storage`, `@deepseek-ai/dsh-session-persistence`, `@deepseek-ai/dsh-tools`, pure YAML-serializable `apply(ctx, config)`). Never create a parallel Agent loop.
- Never push to remote unless explicitly requested by the user.

## Verification

Run the full check suite from the repository root:

```bash
pnpm check:all
```
