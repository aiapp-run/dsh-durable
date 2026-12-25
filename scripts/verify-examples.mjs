import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = fileURLToPath(import.meta.url);
const REPO_ROOT = resolve(HERE, '..', '..');

function resolveEsbuildBinary() {
  const candidates = [
    join(REPO_ROOT, 'node_modules', '.bin', 'esbuild'),
    resolve(REPO_ROOT, '..', 'aiapp-dsh', 'node_modules', '.bin', 'esbuild'),
    resolve(REPO_ROOT, '..', 'aiapp-core', 'node_modules', '.bin', 'esbuild'),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  throw new Error('Could not locate esbuild binary for cloudflare-worker example verification.');
}

// 1. Run node-local automated smoke test.
execFileSync(process.execPath, ['--test', join(REPO_ROOT, 'examples', 'node-local', 'smoke.test.mjs')], {
  cwd: REPO_ROOT,
  stdio: 'inherit',
});

// 2. Bundle cloudflare-worker example with workerd conditions and verify exports.
const esbuild = resolveEsbuildBinary();
const tmpDir = mkdtempSync(join(tmpdir(), 'dsh-durable-cf-example-'));
try {
  const outFile = join(tmpDir, 'worker.bundle.mjs');
  execFileSync(
    esbuild,
    [
      join(REPO_ROOT, 'examples', 'cloudflare-worker', 'worker.ts'),
      '--bundle',
      '--format=esm',
      '--platform=neutral',
      '--main-fields=module,main',
      '--conditions=workerd,worker,browser,default',
      '--external:cloudflare:workers',
      '--external:node:*',
      `--outfile=${outFile}`,
    ],
    { cwd: REPO_ROOT, stdio: 'pipe' },
  );
  const bundled = readFileSync(outFile, 'utf8');
  assert.ok(bundled.length > 512, 'cloudflare-worker bundle must be non-empty');
  assert.ok(bundled.includes('AgentDurableObject'), 'cloudflare-worker bundle must export AgentDurableObject');
  console.log(`Examples verification passed (node-local smoke + cloudflare-worker bundle ${bundled.length} bytes).`);
} finally {
  rmSync(tmpDir, { recursive: true, force: true });
}
