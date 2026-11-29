/**
 * The key hash tag by the Redis Cluster rule: from the FIRST `{` to the first `}` after
 * it; empty between them or no `}` — no tag, and the whole key is hashed.
 * So `app{}{t}` and `{}x{t}` carry no tag even though they contain `{t}`: the regex
 * "there is a non-empty `{…}`" accepted them, while Redis would put the group keys in different
 * slots — `CROSSSLOT` on the first `acquireMany` in production.
 */
export function redisHashTag(key: string): string | null {
  const open = key.indexOf('{');
  if (open === -1) {
    return null;
  }
  const close = key.indexOf('}', open + 1);
  if (close === -1 || close === open + 1) {
    return null;
  }
  return key.slice(open + 1, close);
}
