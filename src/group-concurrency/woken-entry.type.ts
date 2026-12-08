/** One woken entry of a line script reply. */
export interface WokenEntry {
  readonly holder: string;
  readonly ticket: string;
  readonly seq: string;
  /** The wake stamp the script wrote: the follow-up scripts act only if it is still the entry's stamp. */
  readonly stamp: string;
}
