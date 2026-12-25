import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = fileURLToPath(import.meta.url);
const REPO_ROOT = resolve(HERE, '..', '..');

function resolveBinary(envVar, name) {
  const candidates = [
    process.env[envVar],
    join(REPO_ROOT, 'node_modules', '.bin', name),
    resolve(REPO_ROOT, '..', 'aiapp-core', 'node_modules', '.bin', name),
  ].filter(Boolean);
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  throw new Error(`Unable to locate "${name}" binary (checked ${candidates.join(', ')})`);
}

const esbuild = resolveBinary('ESBUILD_BIN', 'esbuild');
const browserDist = join(REPO_ROOT, 'packages', 'dsh-durable', 'dist', 'browser.js');
if (!existsSync(browserDist)) {
  throw new Error(`Missing built browser entrypoint: ${browserDist} (run pnpm build first)`);
}

const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-browser-bundle-'));
try {
  const entry = join(dir, 'entry.mjs');
  const outfile = join(dir, 'bundle.js');
  const metafile = join(dir, 'meta.json');
  writeFileSync(entry, `export * from ${JSON.stringify(browserDist)};\n`);
  execFileSync(
    esbuild,
    [entry, '--bundle', '--platform=browser', '--format=esm', `--outfile=${outfile}`, `--metafile=${metafile}`],
    { stdio: 'pipe' },
  );

  const code = readFileSync(outfile, 'utf8');
  const meta = JSON.parse(readFileSync(metafile, 'utf8'));
  const outputMeta = Object.values(meta.outputs)[0];
  const externalImports = outputMeta.imports.filter(imp => imp.external).map(imp => imp.path);
  const nodeMatches = code.match(/node:[a-z_]+/g) ?? [];
  const cfMatches = code.match(/cloudflare:[a-z_]+/g) ?? [];

  if (externalImports.length > 0 || nodeMatches.length > 0 || cfMatches.length > 0) {
    console.error(
      `Browser bundle purity failed: external_imports=${JSON.stringify(externalImports)} node_matches=${JSON.stringify(nodeMatches)} cf_matches=${JSON.stringify(cfMatches)}`,
    );
    process.exit(1);
  }

  console.log(
    `Browser bundle check passed: bytes=${Buffer.byteLength(code)}, external_imports=[], node_matches=[]`,
  );
} finally {
  rmSync(dir, { recursive: true, force: true });
}
