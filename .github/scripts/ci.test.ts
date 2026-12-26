import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { parse } from 'yaml';

interface Step {
  name?: string;
  id?: string;
  if?: string;
  uses?: string;
  run?: string;
  env?: Record<string, string>;
  with?: Record<string, unknown>;
  'continue-on-error'?: boolean;
}

interface Job {
  name: string;
  if?: string;
  needs?: string | string[];
  outputs?: Record<string, string>;
  'continue-on-error'?: boolean;
  'timeout-minutes': number;
  steps: Step[];
}

interface Workflow {
  on: { pull_request: null; push: { branches: string[] } };
  permissions: { contents: string };
  jobs: Record<string, Job> & {
    ci: Job & { needs: string[] };
    alert: Job;
  };
}

function read(name: string): unknown {
  return parse(readFileSync(`.github/workflows/${name}.yml`, 'utf8'));
}

const workflow = read('pr_checks') as Workflow;
const { jobs } = workflow;
const release = read('release-notice') as { jobs: { notify: Job } };
const security = read('security') as { jobs: Record<string, Job> & { notify: Job } };
const posts = [
  {
    file: 'pr_checks.yml',
    job: jobs.alert,
    message: 'checks',
    secret: 'PERMITIO_RND_SLACK_WEBHOOK_URL',
    noWebhook: 'warn',
    text: ':rotating_light: permitio/opa-nats CI did not pass on main.',
  },
  {
    file: 'release-notice.yml',
    job: release.jobs.notify,
    message: 'release',
    secret: 'PERMITIO_RND_SLACK_WEBHOOK_URL',
    noWebhook: undefined,
    text:
      ':rotating_light: GitHub published a release of permitio/opa-nats. ' +
      'The release announcement could not be sent.',
  },
  {
    file: 'security.yml',
    job: security.jobs.notify,
    message: 'security-scan',
    secret: 'PERMITIO_SECURITY_ALERTS_SLACK_WEBHOOK_URL',
    noWebhook: undefined,
    text:
      ':rotating_light: Security alert: the weekly security scan of permitio/opa-nats ' +
      "could not post its results, so nothing is known about this week's scan.",
  },
];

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

for (const { file, job, message, secret, noWebhook, text } of posts) {
  const [post, fallback] = job.steps.slice(-2);
  assert.ok(post && fallback);

  test(`${file} posts with the pinned action, and only its last two steps read the webhook`, () => {
    const webhook = `\${{ secrets.${secret} }}`;
    assert.match(post.uses ?? '', /^permitio\/actions\/slack-notify@[a-f0-9]{40}$/u);
    assert.equal(post.id, 'post');
    assert.equal(post.with?.['message'], message);
    assert.equal(post.with?.['needs'], '${{ toJSON(needs) }}');
    assert.equal(post.with?.['webhook-url'], webhook);
    assert.equal(fallback.env?.['WEBHOOK'], webhook);
    assert.doesNotMatch(JSON.stringify(job.steps.slice(0, -2)), /secrets\./u);
    assert.equal(fallback.if, "${{ always() && steps.post.outputs.outcome == '' }}");
    // A message that was not posted fails the run, and a dry run posts nothing.
    for (const part of [job, post, fallback]) assert.equal(part['continue-on-error'], undefined);
    assert.equal(post.with?.['if-no-webhook'], noWebhook);
    assert.equal(post.with?.['dry-run'], undefined);
  });

  test(`${file} posts a fixed text when the action did not start`, (context) => {
    const folder = tempDirectory(context);
    writeFileSync(
      join(folder, 'curl'),
      '#!/usr/bin/env bash\nset -euo pipefail\n' +
        '[[ "$*" == *--fail* && "$*" != *hooks.slack.com* ]] || exit 3\ncat >payload.json\n' +
        'while [[ $1 != --config ]]; do shift; done\ncat "$2" >config\nexit "$STATUS"\n',
      { mode: 0o700 },
    );
    // Nothing escapes the text, so these are all the values that it can hold.
    const values: Record<string, string> = {
      'github.server_url': 'https://github.com',
      'github.repository': 'permitio/opa-nats',
      'github.run_id': '42',
    };
    const fill = (value = '') =>
      value.replaceAll(/\$\{\{ (.+?) \}\}/gu, (_match, name: string) => {
        assert.ok(values[name], `${name} is not a value for this text`);
        return values[name];
      });
    const url = 'https://hooks.slack.com/services/T000/B000/planted';
    const script = fallback.run ?? '';
    assert.doesNotMatch(script, /\$\{\{/u);
    const run = (status: string) =>
      spawnSync('bash', ['-euo', 'pipefail', '-c', script], {
        cwd: folder,
        encoding: 'utf8',
        env: {
          PATH: `${folder}:${process.env['PATH']}`,
          WEBHOOK: url,
          TEXT: fill(fallback.env?.['TEXT']),
          RUN: fill(fallback.env?.['RUN']),
          STATUS: status,
        },
      });
    assert.equal(run('0').status, 0);
    const link = '<https://github.com/permitio/opa-nats/actions/runs/42|View the run>';
    const payload = readFileSync(join(folder, 'payload.json'), 'utf8');
    assert.deepEqual(JSON.parse(payload), { text: `${text} ${link}` });
    assert.equal(readFileSync(join(folder, 'config'), 'utf8'), `url = "${url}"\n`);
    const refused = run('22');
    assert.equal(refused.status, 22);
    assert.doesNotMatch(refused.stdout + refused.stderr, /planted/u);
  });
}

test('the CI alert runs after a CI result on main that is not a success', () => {
  assert.equal(jobs.alert.needs, 'ci');
  assert.equal(
    jobs.alert.if,
    "always() && github.ref == 'refs/heads/main' && needs.ci.result != 'success'",
  );
});

test('the release announcement knows the tag of the latest release, or its run fails', (context) => {
  const [latest, post] = release.jobs.notify.steps;
  assert.ok(latest?.run && post);
  assert.equal(post.if, '${{ always() }}');
  assert.equal(post.with?.['steps'], '${{ toJSON(steps) }}');
  const config = JSON.parse(String(post.with['config'])) as { latest: string };
  assert.equal(config.latest, `{steps.${latest.id}.outputs.tag}`);
  const folder = tempDirectory(context);
  const output = join(folder, 'output');
  const run = (body: string) => {
    writeFileSync(join(folder, 'gh'), `#!/usr/bin/env bash\nset -euo pipefail\n${body}\n`, {
      mode: 0o700,
    });
    writeFileSync(output, '');
    const { status } = spawnSync('bash', ['-euo', 'pipefail', '-c', latest.run ?? ''], {
      env: {
        PATH: `${folder}:${process.env['PATH']}`,
        GITHUB_REPOSITORY: 'permitio/opa-nats',
        GITHUB_OUTPUT: output,
      },
    });
    return { status, output: readFileSync(output, 'utf8') };
  };
  const answer = `[[ "$*" == 'api repos/permitio/opa-nats/releases/latest --jq .tag_name' ]] || exit 3`;
  assert.deepEqual(run(`${answer}; echo v1.2.3`), { status: 0, output: 'tag=v1.2.3\n' });
  for (const body of ['exit 1', 'exit 0']) {
    assert.deepEqual(run(body), { status: 1, output: '' });
  }
});

test('the weekly message covers every scan and names what the workflow has', () => {
  const { notify, ...scans } = security.jobs;
  assert.deepEqual([notify.needs].flat().toSorted(), Object.keys(scans).toSorted());
  for (const step of notify.steps) assert.match(step.if ?? '', /^\$\{\{ always\(\)/u, step.name);
  const post = notify.steps.at(-2);
  assert.equal(post?.with?.['steps'], '${{ toJSON(steps) }}');
  const { parts } = JSON.parse(String(post.with?.['config'])) as {
    parts: { type: string; format?: string; job?: string; step?: string; file?: string }[];
  };
  assert.deepEqual(parts.flatMap(({ job }) => job ?? []).toSorted(), Object.keys(scans).toSorted());
  const ids = notify.steps.map((step) => step.id);
  for (const { step } of parts) assert.ok(step === undefined || ids.includes(step), step);

  const download = notify.steps.find(({ id }) => id === 'download');
  assert.equal(download?.['continue-on-error'], true);
  assert.equal(download.with?.['pattern'], '*-audit');
  assert.equal(download.with?.['merge-multiple'], true);
  const folder = String(download.with?.['path']).replace('${{ runner.temp }}', '');
  // The action reads what the scanners wrote, not the summaries of audit-runtime.sh.
  const files = { govulncheck: 'go-raw.json', trivy: 'image-raw.json', 'pnpm-audit': 'audit.json' };
  const reports = parts.filter(({ type }) => type === 'report');
  assert.deepEqual(
    Object.fromEntries(reports.map(({ format, file }) => [format, file])),
    Object.fromEntries(
      Object.entries(files).map(([format, file]) => [format, `{env.RUNNER_TEMP}${folder}/${file}`]),
    ),
  );
  for (const { job = '', step, file } of reports) {
    assert.equal(step, 'download');
    const upload = scans[job]?.steps.at(-1)?.with;
    assert.match(String(upload?.['name']), /-audit$/u);
    assert.equal(upload?.['path'], `\${{ runner.temp }}/${file?.split('/').at(-1)}`);
  }
  assert.ok(scans['gitleaks']?.outputs?.['findings']);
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
  write(
    'trivy',
    '[[ "$*" == *--list-all-pkgs* ]] || exit 3; ' +
      'cp "$RUNNER_TEMP/fixture" "$RUNNER_TEMP/image-raw.json"',
  );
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
  assert.equal(readFileSync(join(folder, 'go-raw.json'), 'utf8'), go);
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
