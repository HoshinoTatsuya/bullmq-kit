import { BULLMQ_KEYS as K } from './bullmq-keys.constant';

/**
 * The Lua function `isQueue(P)`: whether a BullMQ queue lives under the prefix `P`. The type
 * is checked before HEXISTS: the same key could turn out to be a job hash or a string,
 * and HEXISTS on a string is a script failure, not "no".
 */
export const IS_QUEUE_LUA = `
local function isQueue(p)
  local meta = p .. ':${K.NESTED_QUEUE_META_SUFFIX}'
  if redis.call('TYPE', meta)['ok'] == 'hash' then
    for _, field in ipairs({ ${K.NESTED_QUEUE_META_FIELDS.map((field) => `'${field}'`).join(', ')} }) do
      if redis.call('HEXISTS', meta, field) == 1 then
        return true
      end
    end
  end
  return redis.call('TYPE', p .. ':${K.NESTED_QUEUE_ID_SUFFIX}')['ok'] == 'string'
end
`;
