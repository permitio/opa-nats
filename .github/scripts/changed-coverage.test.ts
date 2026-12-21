import assert from 'node:assert/strict';
import { test } from 'node:test';
import { checkCoverage } from '#ci/changed-coverage.ts';

const file = 'pkg/natsstore/plugin.go';
const header = `diff --git a/${file} b/${file}\n--- a/${file}\n+++ b/${file}\n`;
const pkg = `github.com/permitio/opa-nats/${file}`;
const report = [
  'mode: atomic',
  `${pkg}:1.2,4.1 1 0`,
  `${pkg}:5.2,9.1 2 1`,
  `${pkg}:9.2,11.4 2 0`,
  `${pkg}:12.2,14.4 0 0`,
].join('\n');

test('coverage includes changed executable lines across hunks at the threshold', () => {
  const patch = `${header}@@ -4 +5,4 @@\n@@ -10 +10 @@`;
  assert.equal(checkCoverage(patch, report), 'Changed Go lines covered: 4/5');
  assert.throws(() => checkCoverage(`${patch}\n@@ -11 +11 @@`, report), /4\/6.*plugin\.go:10/u);
});

test('deletions, documentation and zero-statement blocks need no new coverage', () => {
  const patch = `${header}@@ -1,2 +1,0 @@\n@@ -4 +4 @@\n@@ -12 +12 @@`;
  assert.match(checkCoverage(patch, report), /No changed lines/u);
  assert.match(checkCoverage('+++ /dev/null\n@@ -1,2 +0,0 @@', report), /No changed lines/u);
});

test('a missing or malformed profile or hunk fails the gate', () => {
  for (const profile of ['', 'mode: atomic', 'mode: atomic\nbroken']) {
    assert.throws(() => checkCoverage(header, profile), /coverage/u);
  }
  assert.throws(() => checkCoverage(`${header}@@ -4 +x @@`, report), /Malformed/u);
  assert.throws(() => checkCoverage('@@ -5 +5 @@', report), /Missing file/u);
});
