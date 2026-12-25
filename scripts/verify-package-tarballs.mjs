import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = fileURLToPath(import.meta.url);
const REPO_ROOT = resolve(HERE, '..', '..');

const PACKAGES = [
  'dsh-durable-core',
  'dsh-durable-cloudflare',
  'dsh-durable-browser',
  'dsh-durable-node',
  'dsh-durable',
];

function validatePackageMetadata(pkgDir) {
  const pkgJsonPath = join(pkgDir, 'package.json');
  const pkg = JSON.parse(readFileSync(pkgJsonPath, 'utf8'));
  assert.equal(pkg.type, 'module', `${pkg.name}: type must be "module"`);
  assert.equal(pkg.sideEffects, false, `${pkg.name}: sideEffects must be false`);
  assert.ok(Array.isArray(pkg.files) && pkg.files.includes('dist'), `${pkg.name}: files must include "dist"`);
  assert.ok(pkg.exports && typeof pkg.exports === 'object', `${pkg.name}: exports must be an object`);

  for (const [subpath, target] of Object.entries(pkg.exports)) {
    assert.ok(target && typeof target === 'object', `${pkg.name} export "${subpath}" must be an object`);
    assert.equal(typeof target.default, 'string', `${pkg.name} export "${subpath}" missing default`);
    assert.equal(typeof target.types, 'string', `${pkg.name} export "${subpath}" missing types`);
    assert.ok(existsSync(join(pkgDir, target.default)), `${pkg.name} export "${subpath}" missing file ${target.default}`);
    assert.ok(existsSync(join(pkgDir, target.types)), `${pkg.name} export "${subpath}" missing types ${target.types}`);
  }
  return pkg;
}

function linkExternalDeps(targetNodeModules, sourceNodeModules) {
  if (!existsSync(sourceNodeModules)) return;
  for (const entry of readdirSync(sourceNodeModules, { withFileTypes: true })) {
    if (entry.name.startsWith('.')) continue;
    if (entry.name === '@aiapp-dsh') continue;
    const srcPath = join(sourceNodeModules, entry.name);
    const destPath = join(targetNodeModules, entry.name);
    if (entry.name.startsWith('@')) {
      mkdirSync(destPath, { recursive: true });
      for (const scoped of readdirSync(srcPath, { withFileTypes: true })) {
        const s = join(srcPath, scoped.name);
        const d = join(destPath, scoped.name);
        if (!existsSync(d)) symlinkSync(s, d, 'dir');
      }
    } else if (!existsSync(destPath)) {
      symlinkSync(srcPath, destPath, 'dir');
    }
  }
}

const tmpRoot = mkdtempSync(join(tmpdir(), 'dsh-durable-tarball-smoke-'));
try {
  const tarDir = join(tmpRoot, 'tarballs');
  const consumerDir = join(tmpRoot, 'consumer');
  const nodeModulesDir = join(consumerDir, 'node_modules');
  const scopeDir = join(nodeModulesDir, '@aiapp-dsh');
  mkdirSync(tarDir, { recursive: true });
  mkdirSync(scopeDir, { recursive: true });

  for (const pkgName of PACKAGES) {
    const pkgDir = join(REPO_ROOT, 'packages', pkgName);
    validatePackageMetadata(pkgDir);

    execFileSync('pnpm', ['pack', '--pack-destination', tarDir], {
      cwd: pkgDir,
      stdio: 'pipe',
    });

    const tgzPattern = new RegExp(`^aiapp-dsh-${pkgName}-\\d.*\\.tgz$`);
    const tarballs = readdirSync(tarDir).filter(f => tgzPattern.test(f));
    assert.equal(tarballs.length, 1, `Expected single tarball for ${pkgName}, got ${JSON.stringify(tarballs)}`);
    const tgzPath = join(tarDir, tarballs[0]);

    const unpackDir = join(scopeDir, pkgName);
    mkdirSync(unpackDir, { recursive: true });
    execFileSync('tar', ['-xzf', tgzPath, '--strip-components=1', '-C', unpackDir], { stdio: 'pipe' });

    assert.equal(existsSync(join(unpackDir, 'src')), false, `${pkgName} tarball must not include src/`);
    assert.equal(existsSync(join(unpackDir, 'tests')), false, `${pkgName} tarball must not include tests/`);
    assert.equal(existsSync(join(unpackDir, 'dist')), true, `${pkgName} tarball must include dist/`);

    const packedPkg = JSON.parse(readFileSync(join(unpackDir, 'package.json'), 'utf8'));
    for (const [depName, depSpec] of Object.entries(packedPkg.dependencies ?? {})) {
      assert.equal(
        typeof depSpec === 'string' && !depSpec.startsWith('workspace:') && !depSpec.startsWith('file:'),
        true,
        `${pkgName} packed dependency "${depName}" must resolve to semver, got "${String(depSpec)}"`,
      );
    }
  }

  // Link upstream @deepseek-ai/*, @types/node, @cloudflare/workers-types offline.
  linkExternalDeps(nodeModulesDir, join(REPO_ROOT, 'node_modules'));
  linkExternalDeps(nodeModulesDir, join(REPO_ROOT, 'packages', 'dsh-durable-core', 'node_modules'));
  linkExternalDeps(nodeModulesDir, join(REPO_ROOT, 'packages', 'dsh-durable-cloudflare', 'node_modules'));

  writeFileSync(
    join(consumerDir, 'package.json'),
    JSON.stringify({ name: 'tarball-smoke-consumer', private: true, type: 'module' }, null, 2),
  );
  writeFileSync(
    join(consumerDir, 'tsconfig.json'),
    JSON.stringify(
      {
        compilerOptions: {
          target: 'ES2023',
          module: 'NodeNext',
          moduleResolution: 'NodeNext',
          strict: true,
          noEmit: true,
          skipLibCheck: true,
        },
        include: ['type-smoke.ts'],
      },
      null,
      2,
    ),
  );

  writeFileSync(
    join(consumerDir, 'type-smoke.ts'),
    `import { DurableSessionPersistence } from '@aiapp-dsh/dsh-durable';
import * as core from '@aiapp-dsh/dsh-durable/core';
import * as harness from '@aiapp-dsh/dsh-durable/harness';
import * as turnRunner from '@aiapp-dsh/dsh-durable/turn-runner';
import * as scheduler from '@aiapp-dsh/dsh-durable/scheduler';
import * as subagent from '@aiapp-dsh/dsh-durable/subagent';
import * as compaction from '@aiapp-dsh/dsh-durable/compaction';
import * as observer from '@aiapp-dsh/dsh-durable/observer';
import * as dshAdapters from '@aiapp-dsh/dsh-durable/dsh-adapters';
import * as sessionStream from '@aiapp-dsh/dsh-durable/session-stream';
import * as wsProtocol from '@aiapp-dsh/dsh-durable/ws-protocol';
import * as controlPlane from '@aiapp-dsh/dsh-durable/control-plane';
import * as entities from '@aiapp-dsh/dsh-durable/entities';
import * as cloudflare from '@aiapp-dsh/dsh-durable/cloudflare';
import * as browser from '@aiapp-dsh/dsh-durable/browser';
import * as nodeRt from '@aiapp-dsh/dsh-durable/node';
import { createDurableSseClient } from '@aiapp-dsh/dsh-durable-browser/sse-client';
import { createDurableControlPlaneClient } from '@aiapp-dsh/dsh-durable-browser/control-plane-client';
import { createDshDurableWorkerRouter, validateRouterSessionId } from '@aiapp-dsh/dsh-durable-cloudflare/worker-router';

void [
  DurableSessionPersistence,
  core.DurableSessionPersistence,
  harness.createDurableHarness,
  turnRunner.createDurableTurnRunner,
  scheduler.createDurableTaskScheduler,
  subagent.createDurableSubagentCoordinator,
  compaction.compactSession,
  observer.emitDurableTrace,
  dshAdapters.createDshLlmTurnAdapter,
  sessionStream.createSessionEventStream,
  wsProtocol.parseServerWsFrame,
  controlPlane.dispatchControlPlaneRequest,
  entities.createDurableEntityStore,
  entities.defineDurableEntity,
  cloudflare.createDshDurableWorkerRouter,
  browser.createDurableControlPlaneClient,
  nodeRt.createNodeDurableRuntime,
  createDurableSseClient,
  createDurableControlPlaneClient,
  createDshDurableWorkerRouter,
  validateRouterSessionId,
];
`,
  );

  const tscBin = join(REPO_ROOT, 'node_modules', '.bin', 'tsc');
  execFileSync(tscBin, ['-p', join(consumerDir, 'tsconfig.json'), '--noEmit'], {
    cwd: consumerDir,
    stdio: 'inherit',
  });

  writeFileSync(
    join(consumerDir, 'runtime-smoke.mjs'),
    `import assert from 'node:assert/strict';
import { DurableSessionPersistence } from '@aiapp-dsh/dsh-durable';
import { createNodeDurableRuntime } from '@aiapp-dsh/dsh-durable/node';
import { createDurableControlPlaneClient, createDurableSseClient } from '@aiapp-dsh/dsh-durable/browser';
import { createDshDurableWorkerRouter, validateRouterSessionId } from '@aiapp-dsh/dsh-durable/cloudflare';

assert.equal(typeof createDurableControlPlaneClient, 'function');
assert.equal(typeof createDurableSseClient, 'function');
assert.equal(typeof createDshDurableWorkerRouter, 'function');
assert.equal(validateRouterSessionId('demo:s1'), true);
assert.equal(validateRouterSessionId('../bad'), false);

const rt = await createNodeDurableRuntime({ filename: ':memory:' });
try {
  assert.ok(rt.sessionPersistence instanceof DurableSessionPersistence);
} finally {
  await rt.shutdown();
}
`,
  );

  execFileSync(process.execPath, [join(consumerDir, 'runtime-smoke.mjs')], {
    cwd: consumerDir,
    stdio: 'inherit',
  });

  console.log('Package tarball & NodeNext type smoke verification passed for all 5 packages.');
} finally {
  rmSync(tmpRoot, { recursive: true, force: true });
}
