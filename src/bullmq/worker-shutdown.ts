import { performance } from 'node:perf_hooks';

import { DelayedError } from 'bullmq';

import { assertTimerMs } from './assert-timer-ms';
import { ShutdownDeadlineError } from './shutdown-deadline.error';
import type { ShutdownReport } from './shutdown-report.type';
import type { ShutdownableWorker } from './shutdownable-worker.type';
import type { TrackedJob } from './tracked-job.type';
import type { WorkerShutdownOptions } from './worker-shutdown-options.type';

/**
 * Graceful shutdown of a BullMQ Worker within the pod grace period. The order of steps
 * is where people go wrong most often:
 *  1. stop taking new jobs (`pause(true)`) without waiting for the running ones —
 *     otherwise the Worker picks up new ones during the drain. A BullMQ pause does not cancel
 *     a blocking wait for a job that has already started: the Worker takes a job that arrives in it
 *     even after the pause (and after `close`). Such a job is not run but
 *     handed back untouched (`moveToDelayed(after handBackDelayMs)` + `DelayedError`,
 *     no attempt is spent) — `handedBack` in the report;
 *  2. wait for STARTED jobs to finish until the deadline (tracked by a processor wrapper,
 *     not by events: a job postponed with `DelayedError` emits neither `completed`
 *     nor `failed`);
 *  3. the deadline passed — abort the jobs' signal, give them `abortGraceMs` and close with
 *     `close(true)`; the drain made it — a plain `close()`;
 *  4. report: whether it made it, which jobs were aborted.
 *
 * ```ts
 * const shutdown = new WorkerShutdown();
 * const worker = new Worker(name, shutdown.track(async (job, token, signal) => { ... }), { connection });
 * shutdown.attach(worker);
 * process.once('SIGTERM', async () => log(await shutdown.close({ deadlineMs: 25_000 })));
 * ```
 */
export class WorkerShutdown {
  private static readonly DEFAULT_ABORT_GRACE_MS = 1_000;
  private static readonly DEFAULT_HAND_BACK_DELAY_MS = 1_000;
  private readonly _inFlight = new Map<TrackedJob, AbortController>();
  private _worker: ShutdownableWorker | undefined;
  private _drained: (() => void) | undefined;
  private _closing: Promise<ShutdownReport> | undefined;
  private _stopping = false;
  private _handBackDelayMs = WorkerShutdown.DEFAULT_HAND_BACK_DELAY_MS;
  private readonly _handedBack: string[] = [];

  /**
   * Processor wrapper: tracks started jobs and a signal aborted by the shutdown
   * deadline (together with BullMQ's own signal, if it passed one).
   */
  public track<J extends TrackedJob, R>(
    processor: (job: J, token: string | undefined, signal: AbortSignal) => Promise<R>,
  ): (job: J, token?: string, signal?: AbortSignal) => Promise<R> {
    return async (job, token, signal) => {
      if (this._stopping && typeof job.moveToDelayed === 'function' && token !== undefined) {
        // Not "now": before the real pause this same Worker would take it again — in a loop.
        await job.moveToDelayed(Date.now() + this._handBackDelayMs, token);
        this._handedBack.push(String(job.id));
        throw new DelayedError();
      }
      const controller = new AbortController();
      this._inFlight.set(job, controller);
      // BullMQ's signal is relayed as an event, not via AbortSignal.any: in some BullMQ versions
      // (5.72) it is not a native AbortSignal, and AbortSignal.any refuses — the job failed.
      const forward = () => controller.abort(signal?.reason);
      if (signal?.aborted === true) {
        forward();
      } else {
        signal?.addEventListener?.('abort', forward, { once: true });
      }
      try {
        return await processor(job, token, controller.signal);
      } finally {
        signal?.removeEventListener?.('abort', forward);
        this._inFlight.delete(job);
        if (this._inFlight.size === 0) {
          this._drained?.();
        }
      }
    };
  }

  public attach(worker: ShutdownableWorker): this {
    this._worker = worker;
    return this;
  }

  /** ids of started and unfinished jobs. */
  public inFlight(): string[] {
    return [...this._inFlight.keys()].map((job) => String(job.id));
  }

  /**
   * Shut down; a repeated call gets the same report. Invalid options are
   * refused BEFORE the first step, and the refusal is not cached: a retry with valid ones shuts down.
   */
  public close(options: WorkerShutdownOptions): Promise<ShutdownReport> {
    if (this._closing === undefined) {
      try {
        assertTimerMs('deadlineMs', options.deadlineMs);
        assertTimerMs('abortGraceMs', options.abortGraceMs ?? WorkerShutdown.DEFAULT_ABORT_GRACE_MS);
        assertTimerMs(
          'handBackDelayMs',
          options.handBackDelayMs ?? WorkerShutdown.DEFAULT_HAND_BACK_DELAY_MS,
        );
      } catch (error) {
        return Promise.reject(error);
      }
      this._closing = this._close(options);
    }
    return this._closing;
  }

  private async _close({
    deadlineMs,
    abortGraceMs = WorkerShutdown.DEFAULT_ABORT_GRACE_MS,
    handBackDelayMs = WorkerShutdown.DEFAULT_HAND_BACK_DELAY_MS,
  }: WorkerShutdownOptions): Promise<ShutdownReport> {
    const worker = this._worker;
    if (worker === undefined) {
      throw new Error('WorkerShutdown: no Worker attached (attach)');
    }
    const started = performance.now();
    this._handBackDelayMs = handBackDelayMs;
    this._stopping = true;
    await worker.pause(true);
    const drained = await this._waitDrained(deadlineMs);
    const interrupted = drained ? [] : this.inFlight();
    if (!drained) {
      for (const controller of this._inFlight.values()) {
        controller.abort(new ShutdownDeadlineError(deadlineMs));
      }
      await this._waitDrained(abortGraceMs);
    }
    await worker.close(!drained);
    return {
      drained,
      interrupted,
      handedBack: [...this._handedBack],
      durationMs: Math.round(performance.now() - started),
    };
  }

  private _waitDrained(ms: number): Promise<boolean> {
    if (this._inFlight.size === 0) {
      return Promise.resolve(true);
    }
    return new Promise<boolean>((resolve) => {
      const timer = setTimeout(() => {
        this._drained = undefined;
        resolve(false);
      }, ms);
      this._drained = () => {
        clearTimeout(timer);
        this._drained = undefined;
        resolve(true);
      };
    });
  }
}
