/** Cleanup log: compatible with the Nest `Logger` and the console. */
export interface CleanupLogger {
  log(message: string): void;
  warn(message: string): void;
  debug?(message: string): void;
}
