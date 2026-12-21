import { main, SECRET_NAME } from '#ci/release-slack.ts';
import { runFailedStep } from '#ci/run-failed-step.ts';
import { RUNNER_ENV, WEBHOOK } from '#ci/slack-testing.ts';
import type { MessagePreview } from '#ci/slack-previews.ts';

export const RELEASE_ENV = {
  ...RUNNER_ENV,
  [SECRET_NAME]: WEBHOOK,
  GITHUB_EVENT_NAME: 'release',
  GITHUB_REF_NAME: 'v0.0.7',
  RELEASE_NAME: 'v0.0.7',
  RELEASE_ID: '7',
  LATEST_ID: '7',
  RELEASE_PRERELEASE: 'false',
};
const workflow = 'release-notice.yml';
const job = 'notify';
export const RELEASE_PREVIEWS: MessagePreview[] = [
  {
    name: 'release',
    workflow,
    job,
    cases: [
      {
        name: 'latest',
        when: 'A maintainer published the latest version.',
        run: main,
        env: RELEASE_ENV,
      },
      {
        name: 'pre-release',
        when: 'A maintainer published a pre-release.',
        run: main,
        env: {
          ...RELEASE_ENV,
          RELEASE_PRERELEASE: 'true',
          LATEST_ID: '',
          GITHUB_REF_NAME: 'v0.0.7-rc.1',
        },
      },
      {
        name: 'maintenance',
        when: 'Another release remains the latest.',
        run: main,
        env: { ...RELEASE_ENV, LATEST_ID: '9' },
      },
      {
        name: 'worst-case',
        when: 'The release title contains Slack markup.',
        run: main,
        env: {
          ...RELEASE_ENV,
          RELEASE_NAME: '<!channel> @here <https://evil.invalid|ping> *bold*',
        },
      },
      {
        name: 'fallback',
        when: 'The announcement failed.',
        run: runFailedStep(workflow, job),
        env: RELEASE_ENV,
      },
    ],
  },
];
