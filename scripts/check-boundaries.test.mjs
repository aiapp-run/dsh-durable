import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { scanBoundaries } from './check-boundaries.mjs';

test('repository source files pass all boundary checks', () => {
  const result = scanBoundaries();
  assert.ok(result.coreFiles > 0, 'Expected core source files');
  assert.ok(result.totalFiles > 0, 'Expected total source files');
  assert.deepEqual(result.violations, []);
});

test('boundary scanner fails closed on host-leakage and unsafe-boundary fixtures', () => {
  const root = mkdtempSync(join(tmpdir(), 'dsh-durable-boundary-'));
  try {
    mkdirSync(join(root, 'packages/dsh-durable-core/src'), { recursive: true });
    mkdirSync(join(root, 'packages/dsh-durable-cloudflare/src'), { recursive: true });

    writeFileSync(
      join(root, 'packages/dsh-durable-core/src/bad-core.ts'),
      [
        "import type { DurableObjectStorage } from '@cloudflare/workers-types';",
        "import { readFileSync } from 'node:fs';",
        'export const a = Buffer.from("x");',
        'export const b = window.location.href;',
        'export const c = JSON.parse("{}");',
        'export const d = (1 as any);',
        'export const e = Number.isInteger(1);',
      ].join('\n'),
    );
    writeFileSync(
      join(root, 'packages/dsh-durable-core/src/payload-scan.ts'),
      'export const ok = (t: string) => JSON.parse(t);\n',
    );
    writeFileSync(
      join(root, 'packages/dsh-durable-cloudflare/src/bad-cf.ts'),
      'export const dec = new TextDecoder();\n',
    );
    mkdirSync(join(root, 'packages/dsh-durable/src'), { recursive: true });
    writeFileSync(
      join(root, 'packages/dsh-durable/src/index.ts'),
      "export * from '@aiapp-dsh/dsh-durable-node';\n",
    );
    mkdirSync(join(root, 'packages/dsh-durable-browser/src'), { recursive: true });
    writeFileSync(
      join(root, 'packages/dsh-durable-browser/src/bad-browser.ts'),
      "import type { DurableKvHandle } from '@aiapp-dsh/dsh-durable-core';\nimport { join } from 'node:path';\nexport type X = DurableKvHandle;\nexport const p = join('a', 'b');\n",
    );

    const result = scanBoundaries(root);
    assert.ok(result.violations.some((v) => v.includes('@cloudflare/*')));
    assert.ok(result.violations.some((v) => v.includes('node:*')));
    assert.ok(result.violations.some((v) => v.includes('Buffer')));
    assert.ok(result.violations.some((v) => v.includes('window')));
    assert.ok(result.violations.some((v) => v.includes('JSON.parse(')));
    assert.ok(result.violations.some((v) => v.includes('as any')));
    assert.ok(result.violations.some((v) => v.includes('Number.isInteger(')));
    assert.ok(result.violations.some((v) => v.includes('new TextDecoder()')));
    assert.ok(result.violations.some((v) => v.includes('core umbrella entrypoint')));
    assert.ok(result.violations.some((v) => v.includes('root @aiapp-dsh/dsh-durable-core barrel import in dsh-durable-browser')));
    assert.ok(result.violations.some((v) => v.includes('node:* import in dsh-durable-browser')));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
