import { join } from 'node:path';

import * as ts from 'typescript';

/**
 * The package's structural ports against the REAL client types: ioredis 5 and 6,
 * BullMQ 5 and 6 (aliases in devDependencies). A port is described by its own interface,
 * and the runtime with a new major version of the client usually works, while the consumer's
 * compilation does not: in ioredis 6 the `stop` argument of `zrange` stopped accepting
 * a number, and `new OrphanedJobsCleanup(redis)` gave TS2345 with working code.
 *
 * The consumer code is compiled by an in-memory TypeScript program: the module
 * `consumer.ts` next to the package sources, package imports from `src`,
 * clients by package name (that is how a consumer resolves them).
 */
const ROOT = join(__dirname, '..');

const consumer = (ioredis: string, bullmq: string): string => `
import { Cluster, Redis } from '${ioredis}';
import { Job, Queue, Worker } from '${bullmq}';
import { FairShare } from './fair-share/fair-share';
import { GroupConcurrency } from './group-concurrency/group-concurrency';
import type { GroupConcurrencyRedis } from './group-concurrency/group-concurrency-redis.type';
import type { SlotSubscriber } from './group-concurrency/slot-subscriber.type';
import { GroupRateLimit } from './group-rate-limit/group-rate-limit';
import { QueueInspector } from './inspect/queue-inspector';
import { OrphanedJobsCleanup } from './orphan-cleanup/orphaned-jobs-cleanup';
import type { CleanupRedis, CleanupScanner } from './orphan-cleanup/types/cleanup-redis.type';
import { acquireOrDelay } from './bullmq/acquire-or-delay';
import { acquireOrPark } from './bullmq/acquire-or-park';
import { bullmqWaker } from './bullmq/bullmq-waker';
import { LineSweeper } from './group-concurrency/line-sweeper';
import { attachDeadLetter } from './bullmq/attach-dead-letter';
import { retryDeadLetter } from './bullmq/retry-dead-letter';
import { WorkerShutdown } from './bullmq/worker-shutdown';
import type { DeadLetterEntry } from './bullmq/dead-letter-entry.type';

declare const redis: Redis;
declare const cluster: Cluster;
declare const worker: Worker;
declare const queue: Queue;
declare const deadLetters: Queue<DeadLetterEntry>;
declare const job: Job;

export const ports: [CleanupRedis, CleanupRedis, CleanupScanner, GroupConcurrencyRedis, GroupConcurrencyRedis, SlotSubscriber] =
  [redis, cluster, redis, redis, cluster, redis.duplicate()];

export const cleanup = new OrphanedJobsCleanup(redis, { queuePrefixes: ['bull:q'] });
export const clusterCleanup = new OrphanedJobsCleanup(cluster, {
  queuePrefixes: ['{bull}:q'],
  scanClients: () => cluster.nodes('master'),
});
export const inspector = new QueueInspector(redis, { queuePrefixes: ['bull:q'] });
export const slots = new GroupConcurrency(redis, { prefix: 'slots', subscriber: redis.duplicate() });
export const clusterSlots = new GroupConcurrency(cluster, { prefix: '{slots}' });
export const fair = new FairShare(redis, { prefix: 'fair' });
export const rate = new GroupRateLimit(redis, { prefix: 'rate' });
export const shutdown = new WorkerShutdown().attach(worker);
export const detach = attachDeadLetter(worker, deadLetters);
export const delayed = (token: string) =>
  acquireOrDelay(job, token, () => slots.acquireDetailed('g', String(job.id), { limit: 1, ttlMs: 1_000 }));
export const retried = (entry: Job<DeadLetterEntry>) => retryDeadLetter(entry, queue);
export const lined = new GroupConcurrency(cluster, { prefix: '{lined}', line: { wake: bullmqWaker([queue]) } });
export const sweeper = new LineSweeper(lined);
export const parked = (token: string) =>
  acquireOrPark(job, token, { slots: lined, group: 'g', holder: String(job.id), slot: { limit: 1, ttlMs: 1_000 } });
// 0.13: a real Job's opts carry the priority the line takes by default; the cap travels with the limit.
export const capped = (token: string) =>
  acquireOrPark(
    job,
    token,
    { slots: lined, group: 'g', holder: String(job.id), slot: { limit: 1, ttlMs: 1_000, maxLineLength: 10 } },
    { priority: job.opts.priority ?? 0, failWhenFull: true },
  );
export const paused = () => lined.pause('g', { forMs: 1_000 });
`;

/** Compilation errors of the consumer code — as text, with the position. */
const diagnosticsFor = (ioredis: string, bullmq: string): string[] => {
  const fileName = join(ROOT, 'src', `consumer-${`${ioredis}-${bullmq}`.replace(/[^a-z0-9-]/gi, '-')}.ts`);
  const options: ts.CompilerOptions = {
    target: ts.ScriptTarget.ES2023,
    lib: ['lib.es2023.d.ts'],
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    strict: true,
    exactOptionalPropertyTypes: true,
    noUncheckedIndexedAccess: true,
    esModuleInterop: true,
    skipLibCheck: true,
    noEmit: true,
    types: ['node'],
  };
  const host = ts.createCompilerHost(options, true);
  const source = consumer(ioredis, bullmq);
  const readFile = host.readFile.bind(host);
  const fileExists = host.fileExists.bind(host);
  const getSourceFile = host.getSourceFile.bind(host);
  host.readFile = (name) => (name === fileName ? source : readFile(name));
  host.fileExists = (name) => name === fileName || fileExists(name);
  host.getSourceFile = (name, version, onError, create) =>
    name === fileName
      ? ts.createSourceFile(name, source, version, true)
      : getSourceFile(name, version, onError, create);
  const program = ts.createProgram([fileName], options, host);
  return ts.getPreEmitDiagnostics(program).map((diagnostic) => {
    const text = ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n');
    const at =
      diagnostic.file && diagnostic.start !== undefined
        ? `${diagnostic.file.fileName.replace(`${ROOT}/`, '')}:${diagnostic.file.getLineAndCharacterOfPosition(diagnostic.start).line + 1}`
        : '';
    return `${at} TS${diagnostic.code}: ${text}`;
  });
};

describe('consumer code compiles with each supported pair of clients', () => {
  it.each([
    ['ioredis', 'bullmq'],
    ['ioredis', 'bullmq-5'],
    ['ioredis-5', 'bullmq-6-oldest'],
    ['ioredis-5', 'bullmq-oldest'],
  ] as const)(
    '%s + %s: no errors',
    (ioredis, bullmq) => {
      expect(diagnosticsFor(ioredis, bullmq)).toEqual([]);
    },
    60_000,
  );

  it('the run goes against the declared ioredis (IOREDIS_UNDER_TEST), not the same latest one', () => {
    const { version } = require('ioredis/package.json') as { version: string };
    expect(Number(version.split('.')[0])).toBe(process.env.IOREDIS_UNDER_TEST === 'ioredis-5' ? 5 : 6);
  });

  it('the check is not idle: an incompatible port gives an error', () => {
    // The same code with a deliberately foreign "client" must not compile: otherwise
    // the green cases above would mean that the imports resolved to any.
    const broken = consumer('node:events', 'bullmq');
    expect(broken).toContain("from 'node:events'");
    expect(diagnosticsFor('node:events', 'bullmq').length).toBeGreaterThan(0);
  }, 60_000);
});
