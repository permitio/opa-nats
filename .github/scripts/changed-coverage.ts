import { readFileSync } from 'node:fs';

const prefix = 'github.com/permitio/opa-nats/';
const minimum = 80;

/** Compare zero-context Git hunks with Go's executed source blocks. */
export function checkCoverage(diff: string, profile: string): string {
  const changed = new Map<string, Set<number>>();
  let lines: Set<number> | undefined;
  for (const line of diff.split('\n')) {
    if (line.startsWith('diff --git ')) {
      lines = undefined;
    } else if (!lines && line.startsWith('+++ ')) {
      if (line === '+++ /dev/null') continue;
      if (!line.startsWith('+++ b/')) throw new Error('Unsupported file path in Go diff.');
      lines = new Set();
      changed.set(prefix + line.slice(6).trimEnd(), lines);
    } else if (line.startsWith('@@ ')) {
      const hunk = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/u.exec(line);
      if (!hunk) throw new Error('Malformed Go diff.');
      const count = Number(hunk[2] ?? 1);
      if (count > 0 && !lines) throw new Error('Missing file name in Go diff.');
      for (let index = 0; index < count; index += 1) lines?.add(Number(hunk[1]) + index);
    }
  }

  const [mode, ...blocks] = profile.trimEnd().split('\n');
  if (mode !== 'mode: atomic' || blocks.length === 0) {
    throw new Error('Missing atomic Go coverage.');
  }
  let total = 0;
  let covered = 0;
  const missed: string[] = [];
  for (const block of blocks) {
    const match = /^(.+\.go):(\d+)\.\d+,(\d+)\.(\d+) (\d+) (\d+)$/u.exec(block);
    if (!match?.[1]?.startsWith(prefix)) throw new Error('Unexpected Go coverage record.');
    const [, file, start, end, column, statements, hits] = match;
    const added = changed.get(file);
    if (!added || Number(statements) === 0) continue;
    const last = Number(end) - (column === '1' ? 1 : 0);
    for (let line = Number(start); line <= last; line += 1) {
      if (!added.has(line)) continue;
      added.delete(line);
      total += 1;
      if (Number(hits) > 0) covered += 1;
      else missed.push(`${file.slice(prefix.length)}:${String(line)}`);
    }
  }
  const summary = `Changed Go lines covered: ${covered}/${total}`;
  if (covered * 100 < total * minimum) {
    throw new Error(`${summary} (need ${minimum}%). Missed ${missed.slice(0, 15).join(', ')}`);
  }
  return total === 0 ? 'No changed lines in Go coverage blocks.' : summary;
}

if (import.meta.main) {
  const [patch, report] = process.argv.slice(2);
  if (!patch || !report) throw new Error('Expected a Go diff and a coverage profile.');
  console.log(checkCoverage(readFileSync(patch, 'utf8'), readFileSync(report, 'utf8')));
}
