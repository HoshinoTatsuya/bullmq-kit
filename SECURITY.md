# Security policy

bullmq-kit keeps limits, parking and cleanup state in Redis next to the queues of BullMQ. A
vulnerability is a way for a job, a group name or a payload to get around a limit it is subject
to, to read, move or delete jobs or state of another group or queue, or to make cleanup remove a
job that is still alive.

## Reporting

Please report vulnerabilities privately through GitHub: the **Security** tab of this repository,
**Report a vulnerability** (a private security advisory). Do not open a public issue or pull request
for something that crosses groups or queues, bypasses a limit or loses jobs.

A useful report says which version, which entry point (a limiter, parking, the worker shutdown,
the dead-letter queue, orphan cleanup or inspection), the BullMQ and Redis versions, the job or
group data that triggers it, and what happened to which keys. A failing spec against a real Redis
(`scripts/with-redis.sh`) is the fastest way to show it.

## What to expect

- An acknowledgement within 7 days.
- A fix, or an explanation of why the behaviour is intended, within 30 days of the acknowledgement;
  a limit the README documents is not a vulnerability unless the report shows the documentation is
  wrong.
- A release with a CHANGELOG entry that credits the reporter, unless they ask not to be named, and a
  published advisory once the fixed version is on npm.

## Supported versions

Only the latest release on npm gets fixes. The package is pre-1.0, so a fix may come in a minor
version that changes the API; such a version has a **Migration** section in the CHANGELOG.
