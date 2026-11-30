/**
 * 构建程序使用的唯一入口。
 *
 * @example
 *   import { BuildCache } from './index.ts';
 *
 *   const cache = await BuildCache.open({ dir: '/var/cache/build', capacityBytes: 2 * 1024 * 1024 * 1024 });
 *   const granted = await cache.request('module:abc', 4096);
 *   if (granted.status === 'granted') {
 *     await cache.write(granted.reservationId, chunk1);
 *     await cache.write(granted.reservationId, chunk2);
 *     await cache.commit(granted.reservationId);
 *   }
 *   const r = await cache.read('module:abc');
 *   if (r.status === 'hit') use(r.data);
 */
export { BuildCache } from './cache.ts';
export {
  CacheError,
  CacheClosedError,
  QuotaExceededError,
  ReservationNotFoundError,
  CorruptStateError,
} from './errors.ts';
export type {
  IBuildCache,
  OpenOptions,
  RequestResult,
  ReadResult,
  EntryInfo,
  CacheStats,
} from './types.ts';
