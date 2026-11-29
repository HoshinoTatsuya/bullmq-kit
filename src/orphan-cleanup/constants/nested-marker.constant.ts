import { BULLMQ_KEYS } from './bullmq-keys.constant';

/**
 * The suffix of a nested queue marker key inside the key space of the cleaned queue:
 * `<P>:meta` or `<P>:id` (group 1 is `P`). A suspicion, not a conclusion: whether it is a
 * queue is decided by the `nestedQueue` script from the key type and fields.
 */
export const NESTED_MARKER = new RegExp(
  `^(.+):(?:${BULLMQ_KEYS.NESTED_QUEUE_META_SUFFIX}|${BULLMQ_KEYS.NESTED_QUEUE_ID_SUFFIX})$`,
);
