/**
 * A refusal text for the report and the log that does not throw itself. A normal value is
 * as `String(value)` (for an error — "Name: message"). But `String()` on a value
 * without a prototype (`Object.create(null)`) or with a throwing `toString` /
 * `Symbol.toPrimitive` throws TypeError — and the branch that handles the refusal
 * would fail the whole run. In that case — `message` if it is a string, otherwise the object tag.
 */
export function errorText(value: unknown): string {
  try {
    return String(value);
  } catch {
    try {
      const message = (value as { message?: unknown } | null)?.message;
      return typeof message === 'string' ? message : Object.prototype.toString.call(value);
    } catch {
      return '[refusal value without text]';
    }
  }
}
