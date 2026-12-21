import { readFile } from 'node:fs/promises';
import { type Finding, parseAudit } from '#ci/pnpm-audit.ts';
import {
  type Block,
  codeSpan,
  contextBlock,
  ended,
  type Env,
  escapeMrkdwn,
  fitLines,
  header,
  type Io,
  type JobResult,
  jobResult,
  optionalCount,
  plural,
  processIo,
  required,
  runContext,
  type RunContext,
  runStep,
  section,
  type SlackPayload,
} from '#ci/slack.ts';

export const SECRET_NAME = 'PERMITIO_SECURITY_ALERTS_SLACK_WEBHOOK_URL';
const levels = {
  unknown: 'UNKNOWN',
  critical: 'CRITICAL',
  high: 'HIGH',
  moderate: 'MEDIUM',
  low: 'LOW',
  info: 'INFO',
} as const;

type Advisory = Omit<Finding, 'severity'> & { severity: keyof typeof levels };

interface Scan {
  result: JobResult;
  download: JobResult;
  report: AuditReport;
}

type AuditReport =
  | { state: 'read'; findings: Advisory[] }
  | { state: 'missing' }
  | { state: 'unreadable' };

interface WeeklyRun {
  context: RunContext;
  audit: Scan;
  go: Scan;
  image: Scan;
  gitleaks: { result: JobResult; findings: number | null };
  dependabot: { open: number | null; oldestDays: number | null };
}

function parseRuntime(input: unknown): Advisory[] {
  const report = input as { scanned?: number; findings?: Record<string, unknown>[] };
  if (
    !Number.isSafeInteger(report.scanned) ||
    (report.scanned ?? 0) < 1 ||
    !Array.isArray(report.findings)
  ) {
    throw new Error('Missing scan evidence.');
  }
  return report.findings.map(({ name, id, severity }) => {
    const level = Object.keys(levels).find(
      (key) => levels[key as keyof typeof levels] === severity,
    );
    if (
      !level ||
      typeof name !== 'string' ||
      !name.trim() ||
      typeof id !== 'string' ||
      !id.trim()
    ) {
      throw new Error('Invalid runtime finding.');
    }
    return { name, id, severity: level as keyof typeof levels };
  });
}

async function readReport(
  path: string,
  parse: (input: unknown) => Advisory[],
): Promise<AuditReport> {
  try {
    const report = JSON.parse(await readFile(path, 'utf8'));
    return { state: 'read', findings: parse(report) };
  } catch (error) {
    const missing = error instanceof Error && 'code' in error && error.code === 'ENOENT';
    return { state: missing ? 'missing' : 'unreadable' };
  }
}

async function weeklyRun(env: Env): Promise<WeeklyRun> {
  const scan = async (name: 'AUDIT' | 'IMAGE' | 'GO'): Promise<Scan> => ({
    result: jobResult(env, `${name}_RESULT`),
    download: jobResult(env, 'AUDIT_DOWNLOAD'),
    report: await readReport(
      required(env, `${name}_FILE`),
      name === 'AUDIT' ? parseAudit : parseRuntime,
    ),
  });
  return {
    context: runContext(env),
    audit: await scan('AUDIT'),
    go: await scan('GO'),
    image: await scan('IMAGE'),
    gitleaks: {
      result: jobResult(env, 'GITLEAKS_RESULT'),
      findings: optionalCount(env, 'GITLEAKS_FINDINGS'),
    },
    dependabot: {
      open: optionalCount(env, 'DEPENDABOT_OPEN'),
      oldestDays: optionalCount(env, 'DEPENDABOT_OLDEST_DAYS'),
    },
  };
}

function auditField({ result, download, report }: WeeklyRun['audit']): string {
  if (result !== 'success') return `:x: Audit ${ended(result)}.`;
  if (download !== 'success') return `:x: Report download ${ended(download)}.`;
  if (report.state !== 'read') return `:x: Report ${report.state}.`;
  if (report.findings.length === 0) return ':white_check_mark: No advisories.';
  return `:warning: ${plural(report.findings.length, 'advisory', 'advisories')}.`;
}

function gitleaksField({ result, findings }: WeeklyRun['gitleaks']): string {
  if (result !== 'success') return `:x: Scan or upload ${ended(result)}.`;
  if (findings === null) return ':x: Missing result.';
  if (!findings) return ':white_check_mark: No findings.';
  return `:warning: ${plural(findings, 'finding', 'findings')} to review in code scanning.`;
}

function dependabotField({ open, oldestDays }: WeeklyRun['dependabot']): string {
  if (open === null || (open > 0 && oldestDays === null)) return ':x: Queue unavailable.';
  if (!open) return ':white_check_mark: No open pull requests.';
  const age = oldestDays ?? 0;
  const icon = age > 7 ? ':warning:' : ':inbox_tray:';
  return `${icon} ${open} open. Oldest is ${plural(age, 'day', 'days')} old.`;
}

/** A quiet run requires results from every scanner, including a successful queue lookup. */
export function buildWeeklyMessage(run: WeeklyRun): SlackPayload | null {
  const { audit, go, image, gitleaks, dependabot, context } = run;
  const scans = [audit, go, image];
  const order = ['critical', 'high', 'moderate', 'low', 'info', 'unknown'];
  const findings = scans
    .flatMap(({ report }) => (report.state === 'read' ? report.findings : []))
    .toSorted((a, b) => order.indexOf(a.severity) - order.indexOf(b.severity));
  const incomplete =
    scans.some(
      (scan) =>
        scan.result !== 'success' || scan.download !== 'success' || scan.report.state !== 'read',
    ) ||
    gitleaks.result !== 'success' ||
    gitleaks.findings === null ||
    dependabot.open === null ||
    (dependabot.open > 0 && dependabot.oldestDays === null);
  if (!incomplete && findings.length === 0 && !gitleaks.findings) return null;
  const failed = scans.every((scan) => scan.report.state !== 'read') && gitleaks.findings === null;
  const severe = findings.some(({ severity }) => severity === 'critical' || severity === 'high');
  const alert = incomplete || severe;
  const title = alert ? ':rotating_light: Security alert' : ':information_source: Security notice';
  const summary = failed ? 'Weekly scan failed for' : 'Weekly security scan of';
  const location = `${escapeMrkdwn(context.repo)} (${escapeMrkdwn(context.branch)})`;
  const text = `${title} · ${summary} ${location}`;
  const fields = [
    `*govulncheck*\n${auditField(go)}`,
    `*Trivy image*\n${auditField(image)}`,
    `*pnpm audit*\n${auditField(audit)}`,
    `*Gitleaks (full history)*\n${gitleaksField(gitleaks)}`,
    `*Dependabot queue*\n${dependabotField(dependabot)}`,
  ];
  const blocks: Block[] = [
    alert ? header(`${title} · ${summary} ${context.repo}`) : section(text),
    { type: 'section', fields: fields.map((field) => ({ type: 'mrkdwn', text: field })) },
  ];
  if (failed) blocks.push(section(`<${context.runUrl}|The run> produced no scan results.`));
  if (findings.length > 0) {
    const lines = findings.map(({ severity, name, id }) => {
      const source = escapeMrkdwn(name);
      return `• ${levels[severity]} ${source} · ${codeSpan(id)}`;
    });
    blocks.push(section(`*Advisories*\n${fitLines(lines, 10)}`));
  }
  blocks.push(contextBlock(context));
  return { text, blocks, unfurl_links: false, unfurl_media: false };
}

/** Publish the weekly summary. Slack errors and invalid inputs fail the workflow step. */
export async function main(io: Io): Promise<number> {
  return runStep(io, async () => {
    const payload = buildWeeklyMessage(await weeklyRun(io.env));
    if (!payload) return { nothing: 'Weekly scans passed with no findings.' };
    return {
      payload,
      what: 'the weekly security report',
      secretName: SECRET_NAME,
      notConfigured: `Set ${SECRET_NAME} to receive weekly security reports.`,
    };
  });
}

if (import.meta.main) process.exitCode = await main(processIo());
