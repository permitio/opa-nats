import {
  codeSpan,
  escapeMrkdwn,
  type Io,
  matching,
  processIo,
  runContext,
  runStep,
  section,
} from '#ci/slack.ts';

export const SECRET_NAME = 'PERMITIO_RND_SLACK_WEBHOOK_URL';

/** Announce a release already published on GitHub. This job has no publishing credentials. */
export async function main(io: Io): Promise<number> {
  const { env } = io;
  return runStep(io, async () => {
    const context = runContext(env);
    const id = matching(env, 'RELEASE_ID', /^\d+$/u);
    const prerelease = matching(env, 'RELEASE_PRERELEASE', /^(?:true|false)$/u);
    let kind = 'Pre-release';
    if (prerelease === 'false') {
      kind = id === matching(env, 'LATEST_ID', /^\d+$/u) ? 'Latest release' : 'Maintenance release';
    }
    const tag = context.branch;
    const title = escapeMrkdwn(env['RELEASE_NAME']?.trim() || tag);
    const text = `${kind} of ${escapeMrkdwn(context.repo)} · ${codeSpan(tag)}`;
    const url = `${context.repoUrl}/releases/tag/${encodeURIComponent(tag)}`;
    return {
      secretName: SECRET_NAME,
      what: 'the GitHub release announcement',
      notConfigured: `Set ${SECRET_NAME} to receive GitHub release announcements.`,
      payload: {
        text,
        blocks: [
          section(`${text}\n${title}`),
          section(`<${url}|View the GitHub release> · <${context.runUrl}|View the run>`),
        ],
        unfurl_links: false,
        unfurl_media: false,
      },
    };
  });
}

if (import.meta.main) process.exitCode = await main(processIo());
