import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = fileURLToPath(import.meta.url);
const DEFAULT_REPO_ROOT = resolve(HERE, '..', '..');

const CORE_FORBIDDEN_PATTERNS = [
  { re: /['"]cloudflare:[^'"]+['"]/, label: 'cloudflare:* import in dsh-durable-core' },
  { re: /['"]@cloudflare\/[^'"]+['"]/, label: '@cloudflare/* import in dsh-durable-core' },
  { re: /['"]node:[^'"]+['"]/, label: 'node:* import in dsh-durable-core' },
  { re: /\bBuffer\b/, label: 'Node Buffer reference in dsh-durable-core' },
  { re: /\bwindow\b/, label: 'DOM window reference in dsh-durable-core' },
  { re: /\bdocument\b/, label: 'DOM document reference in dsh-durable-core' },
  { re: /\bnavigator\b/, label: 'DOM navigator reference in dsh-durable-core' },
];

const GENERAL_FORBIDDEN_PATTERNS = [
  { re: /\bNumber\.isInteger\s*\(/, label: 'Number.isInteger( (use Number.isSafeInteger())' },
  { re: /new\s+TextDecoder\s*\(\s*\)/, label: 'non-fatal new TextDecoder() (use fatal: true)' },
  { re: /@ts-ignore|@ts-expect-error/, label: '@ts-ignore / @ts-expect-error' },
  { re: /\bas\s+any\b|\bas\s+unknown\s+as\b/, label: 'as any / as unknown as' },
  { re: /\bJSON\.parse\s*\(/, label: 'bare JSON.parse( (use parseSafeJson)', allowFile: 'payload-scan.ts' },
  { re: /\.(?:text|json)\s*\(\s*\)/, label: 'unbounded .text() / .json() (use bounded helper)', allowFile: 'payload-scan.ts' },
];

const BROWSER_FORBIDDEN_PATTERNS = [
  { re: /['"]cloudflare:[^'"]+['"]/, label: 'cloudflare:* import in dsh-durable-browser' },
  { re: /['"]@cloudflare\/[^'"]+['"]/, label: '@cloudflare/* import in dsh-durable-browser' },
  { re: /['"]node:[^'"]+['"]/, label: 'node:* import in dsh-durable-browser' },
  { re: /\bBuffer\b/, label: 'Node Buffer reference in dsh-durable-browser' },
  { re: /['"]@aiapp-dsh\/dsh-durable-core['"]/, label: 'root @aiapp-dsh/dsh-durable-core barrel import in dsh-durable-browser (use pure subpath like /contracts, /payload-scan, /ws-protocol)' },
];

const UMBRELLA_CORE_ENTRYPOINTS = ['index.ts', 'core.ts', 'harness.ts', 'turn-runner.ts', 'scheduler.ts', 'observer.ts', 'subagent.ts', 'compaction.ts', 'dsh-adapters.ts', 'session-stream.ts', 'ws-protocol.ts', 'control-plane.ts', 'entities.ts'];

const UMBRELLA_FORBIDDEN_IMPORTS = [
  { re: /['"]@aiapp-dsh\/dsh-durable-(?:cloudflare|browser|node)['"]/, label: 'runtime-specific @aiapp-dsh/dsh-durable-* import in core umbrella entrypoint' },
  { re: /['"]\.\/(?:cloudflare|browser|node)(?:\.[jt]s)?['"]/, label: 'relative runtime-specific import in core umbrella entrypoint' },
];

function collectSourceFiles(dirAbs, out = []) {
  if (!existsSync(dirAbs)) return out;
  for (const entry of readdirSync(dirAbs, { withFileTypes: true })) {
    if (entry.isDirectory()) {
      if (entry.name === 'node_modules' || entry.name === 'dist' || entry.name === '.git') continue;
      collectSourceFiles(join(dirAbs, entry.name), out);
      continue;
    }
    if (!entry.isFile()) continue;
    if (entry.name.endsWith('.ts') || entry.name.endsWith('.tsx') || entry.name.endsWith('.mjs')) {
      if (!entry.name.includes('.test.') && !entry.name.includes('.spec.')) {
        out.push(join(dirAbs, entry.name));
      }
    }
  }
  return out.sort();
}

export function scanBoundaries(repoRoot = DEFAULT_REPO_ROOT) {
  const violations = [];
  const coreSrc = join(repoRoot, 'packages', 'dsh-durable-core', 'src');
  const coreFiles = collectSourceFiles(coreSrc);

  for (const fileAbs of coreFiles) {
    const lines = readFileSync(fileAbs, 'utf8').split(/\r?\n/);
    for (const rule of CORE_FORBIDDEN_PATTERNS) {
      for (let i = 0; i < lines.length; i += 1) {
        const line = lines[i] ?? '';
        if (rule.re.test(line)) {
          violations.push(`${rule.label}: ${relative(repoRoot, fileAbs)}:${i + 1}: ${line.trim()}`);
        }
      }
    }
  }

  const browserSrc = join(repoRoot, 'packages', 'dsh-durable-browser', 'src');
  for (const fileAbs of collectSourceFiles(browserSrc)) {
    const lines = readFileSync(fileAbs, 'utf8').split(/\r?\n/);
    for (const rule of BROWSER_FORBIDDEN_PATTERNS) {
      for (let i = 0; i < lines.length; i += 1) {
        const line = lines[i] ?? '';
        if (rule.re.test(line)) {
          violations.push(`${rule.label}: ${relative(repoRoot, fileAbs)}:${i + 1}: ${line.trim()}`);
        }
      }
    }
  }

  const umbrellaSrc = join(repoRoot, 'packages', 'dsh-durable', 'src');
  for (const entryName of UMBRELLA_CORE_ENTRYPOINTS) {
    const fileAbs = join(umbrellaSrc, entryName);
    if (!existsSync(fileAbs)) continue;
    const lines = readFileSync(fileAbs, 'utf8').split(/\r?\n/);
    for (const rule of [...CORE_FORBIDDEN_PATTERNS, ...UMBRELLA_FORBIDDEN_IMPORTS]) {
      for (let i = 0; i < lines.length; i += 1) {
        const line = lines[i] ?? '';
        if (rule.re.test(line)) {
          violations.push(`${rule.label}: ${relative(repoRoot, fileAbs)}:${i + 1}: ${line.trim()}`);
        }
      }
    }
  }

  const pkgDirs = ['dsh-durable-core', 'dsh-durable-cloudflare', 'dsh-durable-browser', 'dsh-durable-node', 'dsh-durable'];
  let totalFiles = 0;
  for (const pkg of pkgDirs) {
    const srcDir = join(repoRoot, 'packages', pkg, 'src');
    const files = collectSourceFiles(srcDir);
    totalFiles += files.length;
    for (const fileAbs of files) {
      const base = fileAbs.split(/[\\/]/).pop() ?? '';
      const lines = readFileSync(fileAbs, 'utf8').split(/\r?\n/);
      for (const rule of GENERAL_FORBIDDEN_PATTERNS) {
        if (rule.allowFile && base === rule.allowFile) continue;
        for (let i = 0; i < lines.length; i += 1) {
          const line = lines[i] ?? '';
          if (rule.re.test(line)) {
            violations.push(`${rule.label}: ${relative(repoRoot, fileAbs)}:${i + 1}: ${line.trim()}`);
          }
        }
      }
    }
  }

  return { coreFiles: coreFiles.length, totalFiles, violations };
}

if (process.argv[1] && resolve(process.argv[1]) === resolve(HERE)) {
  const result = scanBoundaries();
  if (result.totalFiles === 0) {
    console.error('No source files found under packages/*/src');
    process.exit(1);
  }
  if (result.violations.length > 0) {
    console.error(`Boundary violations found (${result.violations.length}):\n${result.violations.join('\n')}`);
    process.exit(1);
  }
  console.log(`Boundary check passed (${result.totalFiles} source files, ${result.coreFiles} core files).`);
}
