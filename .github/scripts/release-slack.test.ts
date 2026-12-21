import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { parse } from 'yaml';
import { RELEASE_ENV } from '#ci/release-previews.ts';
import { main } from '#ci/release-slack.ts';
import { posted, recordingIo } from '#ci/slack-testing.ts';

test('release notification reads from main after publication', () => {
  const workflow = parse(readFileSync('.github/workflows/release-notice.yml', 'utf8'));
  assert.deepEqual(workflow.on, { release: { types: ['published'] } });
  assert.deepEqual(workflow.permissions, { contents: 'read' });
  assert.deepEqual(Object.keys(workflow.jobs), ['notify']);
  assert.equal(workflow.jobs.notify.steps[0].with.ref, 'main');
});

for (const [kind, changes] of [
  ['Latest release', {}],
  ['Maintenance release', { LATEST_ID: '9' }],
  ['Pre-release', { RELEASE_PRERELEASE: 'true', LATEST_ID: '' }],
] as const) {
  test(`announce ${kind}`, async () => {
    const { io, recorded } = recordingIo({
      ...RELEASE_ENV,
      ...changes,
      RELEASE_NAME: 'Demo <@here> title',
    });
    assert.equal(await main(io), 0);
    const [payload] = posted(recorded);
    assert.ok(payload);
    assert.ok(payload.text.includes(kind));
    const blocks = JSON.stringify(payload.blocks);
    assert.match(blocks, /releases\/tag\/v0\.0\.7/u);
    assert.doesNotMatch(blocks, /<@here>/u);
  });
}
test('an incomplete latest release lookup cannot mislabel a release', async () => {
  const { io, recorded } = recordingIo({ ...RELEASE_ENV, LATEST_ID: '' });
  assert.equal(await main(io), 2);
  assert.equal(recorded.calls.length, 0);
});
