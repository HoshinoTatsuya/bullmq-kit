import type { GoneEntry } from './gone-entry.type';

/** What one wake found: whether it moved the job, and the entry to remove if the job is gone. */
export interface WakeResult {
  readonly moved: boolean;
  readonly gone: GoneEntry | null;
}
