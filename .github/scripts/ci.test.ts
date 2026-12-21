import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { parse } from 'yaml';
import { WEBHOOK } from '#ci/slack-testing.ts';

interface Job {
  name: string;
  if?: string;
  'timeout-minutes': number;
  steps: { run?: string }[];
}

interface Workflow {
  on: { pull_request: null; push: { branches: string[] } };
  permissions: { contents: string };
  jobs: Record<string, Job> & {
    ci: Job & { needs: string[] };
    alert: Job;
  };
}

const workflow = parse(readFileSync('.github/workflows/pr_checks.yml', 'utf8')) as Workflow;
const { jobs } = workflow;

test('CI protects every PR and requires every relevant job', () => {
  assert.deepEqual(workflow.on, { pull_request: null, push: { branches: ['main'] } });
  assert.deepEqual(workflow.permissions, { contents: 'read' });
  for (const job of Object.values(jobs)) {
    assert.ok(job['timeout-minutes'] > 0);
  }
  assert.equal(jobs.ci.name, 'CI');
  assert.equal(jobs.ci.if, 'always()');
  const gates = Object.keys(jobs).filter((name) => name !== 'ci' && name !== 'alert');
  assert.deepEqual(jobs.ci.needs.toSorted(), gates.toSorted());
});

test('a cancelled, failed or unexpectedly skipped check blocks CI', () => {
  const gate = jobs.ci.steps[0]?.run;
  assert.ok(gate);
  for (const event of ['pull_request', 'push']) {
    const results = Object.fromEntries(
      jobs.ci.needs.map((name) => [
        name,
        { result: name === 'review' && event === 'push' ? 'skipped' : 'success' },
      ]),
    );
    const run = (overrides: Record<string, { result: string }>): number | null =>
      spawnSync('bash', ['-euo', 'pipefail', '-c', gate], {
        env: { GITHUB_EVENT_NAME: event, RESULTS: JSON.stringify({ ...results, ...overrides }) },
      }).status;
    assert.equal(run({}), 0);
    for (const name of jobs.ci.needs) {
      for (const result of ['failure', 'cancelled', 'skipped']) {
        if (results[name]?.result !== result) {
          assert.equal(run({ [name]: { result } }), 1);
        }
      }
    }
  }
});

function tempDirectory(context: TestContext) {
  const folder = mkdtempSync(join(tmpdir(), 'opa-nats-ci-'));
  context.after(() => rmSync(folder, { recursive: true }));
  return folder;
}

test('a failed gate on main links the run, and a refused Slack post fails', (context) => {
  const alert = jobs.alert.steps[0]?.run;
  assert.ok(alert);
  const folder = tempDirectory(context);
  writeFileSync(join(folder, 'curl'), '#!/usr/bin/env bash\nset -euo pipefail\ncat\nexit 22\n', {
    mode: 0o700,
  });
  const run = (webhook: string) =>
    spawnSync('bash', ['-euo', 'pipefail', '-c', alert], {
      encoding: 'utf8',
      env: {
        PATH: `${folder}:${process.env['PATH']}`,
        WEBHOOK: webhook,
        GITHUB_SERVER_URL: 'https://github.com',
        GITHUB_REPOSITORY: 'example/sdk',
        GITHUB_RUN_ID: '123',
      },
    });
  const missing = run('');
  assert.equal(missing.status, 0);
  assert.match(missing.stdout, /notice/u);
  assert.equal(run('https://example.invalid').status, 1);
  const refused = run(WEBHOOK);
  assert.equal(refused.status, 22);
  assert.match(refused.stdout, /example\/sdk\/actions\/runs\/123/u);
});

test('an unverified Gitleaks download is rejected before extraction', (context) => {
  const folder = tempDirectory(context);
  writeFileSync(
    join(folder, 'curl'),
    '#!/usr/bin/env bash\nset -euo pipefail\necho invalid > "$RUNNER_TEMP/gitleaks.tar.gz"\n',
    { mode: 0o700 },
  );
  const result = spawnSync('bash', ['.github/scripts/install-gitleaks.sh'], {
    encoding: 'utf8',
    env: { RUNNER_TEMP: folder, PATH: `${folder}:${process.env['PATH']}`, LC_ALL: 'C' },
  });
  assert.equal(result.status, 2);
  assert.match(result.stderr, /Gitleaks checksum mismatch/u);
});

test('Gitleaks rejects empty scans, failed git commands and findings', (context) => {
  const folder = tempDirectory(context);
  const scan = (message: string, code: number) => {
    writeFileSync(
      join(folder, 'gitleaks'),
      `#!/usr/bin/env bash\nset -euo pipefail\necho "${message}"\nexit ${code}\n`,
      { mode: 0o700 },
    );
    return spawnSync('bash', ['.github/scripts/scan-commits.sh'], {
      env: {
        PATH: `${folder}:${process.env['PATH']}`,
        RUNNER_TEMP: folder,
        SCAN_BASE: 'a'.repeat(40),
        SCAN_HEAD: 'b'.repeat(40),
      },
    }).status;
  };
  writeFileSync(
    join(folder, 'git'),
    `#!/usr/bin/env bash
set -euo pipefail
case "$1" in
rev-parse) echo false ;;
rev-list) echo 1 ;;
cat-file) exit 0 ;;
*) exit 2 ;;
esac
`,
    { mode: 0o700 },
  );
  assert.equal(scan('1 commits scanned.', 0), 0);
  assert.equal(scan('0 commits scanned.', 0), 2);
  assert.equal(scan('1 commits scanned. stderr is not empty', 0), 2);
  assert.equal(scan('1 commits scanned.', 10), 1);
  assert.equal(scan('1 commits scanned.', 127), 2);
});

test('Node reports must contain test cases and reject skips in nested suites', (context) => {
  const file = join(tempDirectory(context), 'node.xml');
  const run = (cases: string) => {
    writeFileSync(file, `<testsuites><testsuite>${cases}</testsuite></testsuites>`);
    return spawnSync('bash', ['.github/scripts/check-workflows.sh', file]).status;
  };
  assert.equal(run(''), 1);
  const good = '<testcase name="worked"/>';
  assert.equal(run(good), 0);
  for (const tag of ['skipped', 'error', 'failure']) {
    assert.equal(run(`${good}<testcase name="bad"><${tag}/></testcase>`), 1);
  }
});

test('protected check display names remain unchanged', () => {
  for (const name of ['Build', 'Lint', 'Test']) {
    assert.equal(jobs[name.toLowerCase()]?.name, name);
  }
});

test('Go reports require both integrations and no failures or skips', (context) => {
  const report = join(tempDirectory(context), 'tests.json');
  const pass = { Package: 'cmd/opa-nats', Action: 'pass' };
  const plugin = { ...pass, Package: 'pkg/natsstore' };
  const success = [
    { ...pass, Test: 'TestIntegration' },
    pass,
    { ...plugin, Test: 'TestMuxedTenantIsolation_Integration' },
    plugin,
  ];
  const run = (events: object[]) => {
    writeFileSync(report, events.map((event) => JSON.stringify(event)).join('\n'));
    return spawnSync('bash', ['.github/scripts/check-go-tests.sh', report]).status;
  };
  assert.equal(run(success), 0);
  assert.equal(run([]), 1);
  assert.equal(run(success.slice(1)), 1);
  assert.equal(run(success.slice(0, 2)), 1);
  assert.equal(run([...success, { ...pass, Package: 'empty' }]), 1);
  for (const Action of ['fail', 'skip', 'build-fail']) {
    assert.equal(run([...success, { ...pass, Action, Test: 'new' }]), 1);
  }
});

const image = (Severity: string, FixedVersion: string) =>
  JSON.stringify({
    ArtifactType: 'container_image',
    Results: [
      {
        Type: 'gobinary',
        Target: 'usr/local/bin/opa',
        Vulnerabilities: [{ PkgName: 'demo', VulnerabilityID: 'CVE-1', Severity, FixedVersion }],
      },
    ],
  });

test('Go and Trivy distinguish findings from scan failures', (context) => {
  const folder = tempDirectory(context);
  const write = (name: string, script: string) => {
    writeFileSync(join(folder, name), `#!/usr/bin/env bash\nset -euo pipefail\n${script}`, {
      mode: 0o700,
    });
  };
  write('govulncheck', 'cat "$RUNNER_TEMP/fixture"');
  write('trivy', 'cp "$RUNNER_TEMP/fixture" "$RUNNER_TEMP/image-raw.json"');
  const run = (scanner: string, raw: string) => {
    writeFileSync(join(folder, 'fixture'), raw);
    return spawnSync(
      'bash',
      ['.github/scripts/audit-runtime.sh', scanner, join(folder, 'summary')],
      {
        env: { RUNNER_TEMP: folder, PATH: `${folder}:${process.env['PATH']}` },
      },
    ).status;
  };
  for (const scanner of ['go', 'image']) {
    for (const report of ['', '{}', '[]', '{"Results":null}', 'oops']) {
      assert.equal(run(scanner, report), 2);
    }
  }
  const go = [
    { config: { scanner_name: 'govulncheck' } },
    { progress: { message: 'Checking packages' } },
    { SBOM: { roots: ['module'], modules: [{ path: 'module' }] } },
  ]
    .map((item) => JSON.stringify(item))
    .join('\n');
  assert.equal(run('go', go), 0);
  assert.equal(run('go', `${go}\n{"finding":{"osv":"GO-1","trace":[{"module":"demo"}]}}`), 1);
  assert.equal(run('go', `${go}\n{"finding":{}}`), 2);
  assert.equal(run('image', image('HIGH', 'v2')), 1);
  assert.equal(run('image', image('HIGH', '')), 0);
  assert.equal(run('image', image('LOW', 'v2')), 0);
  assert.equal(run('image', image('invalid', 'v2')), 2);
  assert.equal(run('image', image('HIGH', 'v2').replace('gobinary', 'other')), 2);
  write('govulncheck', 'exit 1');
  write('trivy', 'exit 1');
  assert.equal(run('go', go), 2);
  assert.equal(run('image', image('LOW', 'v2')), 2);
});

test('tool output cannot inject commands and failure still reaches the runner', () => {
  for (const status of [0, 1]) {
    const command = `source .github/scripts/guard-output.sh; echo "::warning::test"; exit ${status}`;
    const result = spawnSync('bash', ['-c', command], { encoding: 'utf8' });
    assert.equal(result.status, status);
    assert.match(result.stdout, /^::stop-commands::([a-f0-9]{48})\n::warning::test\n::\1::\n$/u);
  }
});
