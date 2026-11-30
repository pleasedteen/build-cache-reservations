/**
 * BuildCache —— 多构建进程共用的本地持久化缓存。
 *
 * 存储布局（缓存根目录）：
 *   state.json              元数据单一事实来源（原子写 + 校验和）
 *   locks/global/           跨进程全局锁（mkdir 目录锁）
 *   locks/sessions/<sid>/   每个写入者会话的锁目录 + 心跳
 *   staging/<rid>.part      暂存正文（提交前任何读取接口都不可见）
 *   blobs/ab/cd/<sha256>    已提交正文，按内容哈希两级分片寻址
 *   tmp/                    提交时的临时落盘文件
 *
 * 容量计费口径：capacityBytes 覆盖“已提交正文 + 已承诺额度（含暂存）”，
 * 元数据与存储引擎开销不计入。暂存按获批额度占用，提交后改按正文实际大小计费。
 */
import { mkdir, readFile, rm, writeFile, open, rename, stat, readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';
import { join, resolve as resolvePath, dirname } from 'node:path';
import { DirectoryLock, Mutex } from './lock.ts';
import { checkProcessLiveness, currentProcessStarttime } from './proc.ts';
import {
  defaultState,
  loadState,
  saveState,
  type CacheState,
  type CommittedEntry,
  type Reservation,
  type SessionRec,
} from './state.ts';
import { CacheClosedError, QuotaExceededError, ReservationNotFoundError } from './errors.ts';
import type {
  CacheStats,
  EntryInfo,
  IBuildCache,
  OpenOptions,
  ReadResult,
  RequestResult,
} from './types.ts';

const DEFAULT_CAPACITY = 1024 * 1024 * 1024; // 1 GiB
const DEFAULT_STALE_SESSION_MS = 30_000;
const HEARTBEAT_INTERVAL_MS = 2_000;
/** 持全局锁期间刷新锁目录心跳的周期，远小于锁的陈旧阈值 */
const LOCK_HEARTBEAT_MS = 5_000;

export class BuildCache implements IBuildCache {
  private readonly rootDir: string;
  private state: CacheState;
  private readonly mutex = new Mutex();
  private readonly globalLock: DirectoryLock;
  private readonly staleSessionMs: number;
  private sessionIdInternal: string | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private closed = false;

  private constructor(rootDir: string, state: CacheState, staleSessionMs: number) {
    this.rootDir = rootDir;
    this.state = state;
    this.staleSessionMs = staleSessionMs;
    this.globalLock = new DirectoryLock({
      lockDir: join(rootDir, 'locks', 'global'),
      staleMs: 30_000,
      timeoutMs: 60_000,
    });
  }

  private get paths() {
    const root = this.rootDir;
    return {
      root,
      state: join(root, 'state.json'),
      sessionsDir: join(root, 'locks', 'sessions'),
      stagingDir: join(root, 'staging'),
      blobsDir: join(root, 'blobs'),
      tmpDir: join(root, 'tmp'),
    };
  }

  private resolve(rel: string): string {
    return resolvePath(this.rootDir, rel);
  }

  get sessionId(): string {
    if (!this.sessionIdInternal) throw new CacheClosedError('缓存尚未完成初始化');
    return this.sessionIdInternal;
  }

  /** 打开（或重开）缓存。重开时自动收尾死亡写入者的未完成写入并归还额度。 */
  static async open(options: OpenOptions): Promise<BuildCache> {
    const rootDir = resolvePath(options.dir);
    const staleSessionMs = options.staleSessionMs ?? DEFAULT_STALE_SESSION_MS;
    const p = {
      root: rootDir,
      state: join(rootDir, 'state.json'),
      globalLock: join(rootDir, 'locks', 'global'),
      sessionsDir: join(rootDir, 'locks', 'sessions'),
      stagingDir: join(rootDir, 'staging'),
      blobsDir: join(rootDir, 'blobs'),
      tmpDir: join(rootDir, 'tmp'),
    };
    // 注意：绝不能预先创建 globalLock 目录——锁的互斥语义依赖“mkdir 已存在即失败”，
    // 预先建好会让 acquire() 永远看到 EEXIST 而死等。
    for (const d of [rootDir, dirname(p.state), p.sessionsDir, p.stagingDir, p.blobsDir, p.tmpDir]) {
      await mkdir(d, { recursive: true });
    }

    const bootLock = new DirectoryLock({ lockDir: p.globalLock, staleMs: 30_000, timeoutMs: 60_000 });
    await bootLock.acquire();
    const bootHeartbeat = setInterval(() => {
      void bootLock.touch().catch(() => undefined);
    }, LOCK_HEARTBEAT_MS);
    bootHeartbeat.unref?.();
    try {
      const loaded = await loadState(p.state);
      const state = loaded ?? defaultState(options.capacityBytes ?? DEFAULT_CAPACITY);
      const cache = new BuildCache(rootDir, state, staleSessionMs);

      const sessionId = randomUUID();
      const lockRel = join('locks', 'sessions', sessionId);
      const lockAbs = join(p.sessionsDir, sessionId);
      await mkdir(lockAbs, { recursive: false });
      const session: SessionRec = {
        id: sessionId,
        pid: process.pid,
        starttime: currentProcessStarttime(),
        lockDir: lockRel,
        createdAt: Date.now(),
        reservationIds: [],
      };
      await writeFile(
        join(lockAbs, 'owner.json'),
        JSON.stringify({ pid: session.pid, starttime: session.starttime, createdAt: session.createdAt }),
        'utf8',
      );
      await writeFile(join(lockAbs, 'heartbeat'), String(Date.now()), 'utf8');

      state.sessions[sessionId] = session;
      await saveState(p.state, state);
      cache.sessionIdInternal = sessionId;

      // 重开收尾：只处理待收尾的写入（死亡会话）与残留临时文件，
      // 不扫描、不校验任何已提交条目及其正文。
      await cache.recoverLocked();

      cache.startHeartbeat();
      return cache;
    } finally {
      clearInterval(bootHeartbeat);
      await bootLock.release();
    }
  }

  /** 所有元数据变更都在“进程内互斥 + 跨进程全局锁”下串行化，每次持锁都重新读盘 */
  private async withGlobalLocked<T>(fn: () => Promise<T>): Promise<T> {
    if (this.closed) throw new CacheClosedError();
    return this.mutex.runExclusive(async () => {
      await this.globalLock.acquire();
      // 持锁期间周期性刷新锁心跳，保证即使单次操作很长（大文件 fsync 等）
      // 也不会被其他进程误判为陈旧而接管
      const lockHeartbeat = setInterval(() => {
        void this.globalLock.touch().catch(() => undefined);
      }, LOCK_HEARTBEAT_MS);
      lockHeartbeat.unref?.();
      try {
        const fresh = await loadState(this.paths.state);
        if (fresh) this.state = fresh;
        return await fn();
      } finally {
        clearInterval(lockHeartbeat);
        await this.globalLock.release();
      }
    });
  }

  private startHeartbeat(): void {
    this.heartbeatTimer = setInterval(() => {
      void this.heartbeatOnce().catch(() => undefined);
    }, HEARTBEAT_INTERVAL_MS);
    this.heartbeatTimer.unref?.();
  }

  private async heartbeatOnce(): Promise<void> {
    const sid = this.sessionIdInternal;
    if (!sid) return;
    const session = this.state.sessions[sid];
    if (!session) return;
    await writeFile(this.resolve(join(session.lockDir, 'heartbeat')), String(Date.now()), 'utf8');
  }

  /** 判定一个会话的写入者是否仍然存活（/proc 确定性结论优先，无法探测时才用心跳兜底） */
  private async sessionAlive(session: SessionRec, now: number): Promise<boolean> {
    const lockAbs = this.resolve(session.lockDir);
    if (!existsSync(lockAbs)) return false;
    const liveness = checkProcessLiveness(session.pid, session.starttime);
    if (liveness === 'alive') return true;
    if (liveness === 'dead') return false; // /proc 已确认死亡，心跳新鲜也是假象
    // unknown：平台不支持 /proc 等，只能用心跳/锁目录 mtime 新鲜度兜底
    try {
      const hb = await stat(join(lockAbs, 'heartbeat'));
      return now - hb.mtimeMs <= this.staleSessionMs;
    } catch {
      const s = await stat(lockAbs);
      return now - s.mtimeMs <= this.staleSessionMs;
    }
  }

  /**
   * 打开时恢复：
   *  - 死亡会话 => 删除其全部暂存、注销额度（容量自动归还）、清锁目录；
   *  - 存活会话 => 额度原样保留，仍可正常提交；
   *  - 清理无主暂存片段与 tmp 残留；
   *  - 已提交条目与 blobs 完全不触碰。
   */
  private async recoverLocked(): Promise<void> {
    const now = Date.now();
    let changed = false;

    for (const [sid, session] of Object.entries(this.state.sessions)) {
      if (sid === this.sessionIdInternal) continue;
      if (await this.sessionAlive(session, now)) continue;

      for (const rid of [...session.reservationIds]) {
        const r = this.state.reservations[rid];
        if (r) {
          await rm(this.resolve(r.stagingPath), { force: true });
          delete this.state.reservations[rid];
          changed = true;
        }
      }
      await rm(this.resolve(session.lockDir), { recursive: true, force: true });
      delete this.state.sessions[sid];
      changed = true;
    }

    // 无主暂存片段（状态里已无对应 reservation 的文件）
    const referenced = new Set(Object.values(this.state.reservations).map((r) => r.stagingPath));
    try {
      for (const name of await readDirSafe(this.paths.stagingDir)) {
        const rel = join('staging', name);
        if (!referenced.has(rel)) {
          await rm(this.resolve(rel), { force: true });
          changed = true;
        }
      }
    } catch {
      // 目录尚不存在时忽略
    }

    // 提交过程中被杀死留下的临时文件
    for (const name of await readDirSafe(this.paths.tmpDir)) {
      await rm(join(this.paths.tmpDir, name), { force: true });
      changed = true;
    }

    if (changed) await saveState(this.paths.state, this.state);
  }

  // ---------------------------------------------------------------- 申请额度

  async request(key: string, bytes: number): Promise<RequestResult> {
    if (!Number.isInteger(bytes) || bytes < 0) {
      throw new TypeError(`bytes 必须是非负整数，收到: ${String(bytes)}`);
    }
    return this.withGlobalLocked(async () => {
      const existing = this.state.entries[key];
      if (existing) {
        // 已提交产物在回收前占用构建键：对该键的申请直接返回已有
        return { status: 'exists', entry: toEntryInfo(existing) };
      }

      const committed = totalCommitted(this.state);
      const reserved = totalReserved(this.state);
      const used = committed + reserved;

      if (used + bytes <= this.state.capacityBytes) {
        return this.grant(key, bytes);
      }

      // 空间不足：额度属于存活写入者，不可回收；可回收的只有已提交正文
      if (reserved + bytes > this.state.capacityBytes) {
        return {
          status: 'denied',
          capacityBytes: this.state.capacityBytes,
          committedBytes: committed,
          reservedBytes: reserved,
          requestedBytes: bytes,
          reclaimableBytes: committed,
          reason: '即使回收全部已提交产物，剩余可承诺空间仍不足以容纳本次申请',
        };
      }

      // 空闲 + 可回收空间足够 => 按回收优先级淘汰，直到放得下。
      // 每一轮都基于“当前”条目重新挑选，避免在被修改的快照上删除错误对象。
      let victim = pickEvictionVictim(this.state);
      while (victim) {
        await this.evictEntry(victim);
        if (totalCommitted(this.state) + reserved + bytes <= this.state.capacityBytes) {
          await saveState(this.paths.state, this.state);
          return this.grant(key, bytes);
        }
        victim = pickEvictionVictim(this.state);
      }

      // 理论上不可达：前面的 reserved + bytes 检查已覆盖
      return {
        status: 'denied',
        capacityBytes: this.state.capacityBytes,
        committedBytes: totalCommitted(this.state),
        reservedBytes: reserved,
        requestedBytes: bytes,
        reclaimableBytes: totalCommitted(this.state),
        reason: '回收后空间仍不足',
      };
    });
  }

  private async grant(key: string, bytes: number): Promise<RequestResult> {
    const id = randomUUID();
    const stagingRel = join('staging', `${id}.part`);
    await mkdir(this.paths.stagingDir, { recursive: true });
    const reservation: Reservation = {
      id,
      key,
      sessionId: this.sessionId,
      grantedBytes: bytes,
      writtenBytes: 0,
      stagingPath: stagingRel,
      createdAt: Date.now(),
    };
    this.state.reservations[id] = reservation;
    this.state.sessions[this.sessionId]!.reservationIds.push(id);
    await saveState(this.paths.state, this.state);
    return { status: 'granted', reservationId: id, grantedBytes: bytes, sessionId: this.sessionId };
  }

  /** 回收一条已提交产物；内容哈希相同的正文仍被其他条目引用时保留文件 */
  private async evictEntry(victim: CommittedEntry): Promise<void> {
    const refs = Object.values(this.state.entries).filter((e) => e.blobPath === victim.blobPath).length;
    if (refs <= 1) {
      await rm(this.resolve(victim.blobPath), { force: true });
    }
    // 始终按键删除当前状态里的对象，不依赖传入快照的身份
    const current = this.state.entries[victim.key];
    if (current) delete this.state.entries[victim.key];
  }

  // ---------------------------------------------------------------- 分段写入

  async write(reservationId: string, chunk: Buffer | string): Promise<{ writtenBytes: number }> {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    return this.withGlobalLocked(async () => {
      const r = this.state.reservations[reservationId];
      if (!r) throw new ReservationNotFoundError(reservationId);
      const attempted = r.writtenBytes + buf.length;
      if (attempted > r.grantedBytes) {
        throw new QuotaExceededError(reservationId, r.grantedBytes, attempted);
      }
      const abs = this.resolve(r.stagingPath);
      await mkdir(dirname(abs), { recursive: true });
      const fh = await open(abs, 'a');
      try {
        await fh.appendFile(buf);
        await fh.sync();
      } finally {
        await fh.close();
      }
      r.writtenBytes = attempted;
      await saveState(this.paths.state, this.state);
      return { writtenBytes: attempted };
    });
  }

  // ---------------------------------------------------------------- 提交

  async commit(
    reservationId: string,
  ): Promise<{ status: 'committed'; entry: EntryInfo } | { status: 'exists'; entry: EntryInfo }> {
    return this.withGlobalLocked(async () => {
      const r = this.state.reservations[reservationId];
      if (!r) throw new ReservationNotFoundError(reservationId);

      const existing = this.state.entries[r.key];
      if (existing) {
        // 同键竞赛：另一份产物已占用该键 => 保留原产物，返回已有，释放本次额度
        await this.releaseReservation(r);
        await saveState(this.paths.state, this.state);
        return { status: 'exists', entry: toEntryInfo(existing) };
      }

      const stagingAbs = this.resolve(r.stagingPath);
      const data = existsSync(stagingAbs) ? await readFile(stagingAbs) : Buffer.alloc(0);
      const sha256 = createHash('sha256').update(data).digest('hex');
      const blobRel = join('blobs', sha256.slice(0, 2), sha256.slice(2, 4), sha256);
      const blobAbs = this.resolve(blobRel);

      if (!existsSync(blobAbs)) {
        await mkdir(dirname(blobAbs), { recursive: true });
        const tmpAbs = join(this.paths.tmpDir, `${r.id}.${randomUUID()}.tmp`);
        const fh = await open(tmpAbs, 'w');
        try {
          await fh.writeFile(data);
          await fh.sync();
        } finally {
          await fh.close();
        }
        await rename(tmpAbs, blobAbs);
      }

      const entry: CommittedEntry = {
        key: r.key,
        size: data.length,
        sha256,
        blobPath: blobRel,
        createdAt: Date.now(),
        lastHitAt: null,
        hitCount: 0,
      };
      this.state.entries[r.key] = entry;
      // 提交成功：暂存额度注销，改按正文实际大小计费
      await this.releaseReservation(r);
      await saveState(this.paths.state, this.state);
      return { status: 'committed', entry: toEntryInfo(entry) };
    });
  }

  /** 注销额度并删除暂存（提交竞赛落败 / 回滚 / 恢复时复用） */
  private async releaseReservation(r: Reservation): Promise<void> {
    await rm(this.resolve(r.stagingPath), { force: true });
    delete this.state.reservations[r.id];
    const session = this.state.sessions[r.sessionId];
    if (session) {
      session.reservationIds = session.reservationIds.filter((id) => id !== r.id);
    }
  }

  // ---------------------------------------------------------------- 回滚

  async rollback(reservationId: string): Promise<void> {
    await this.withGlobalLocked(async () => {
      const r = this.state.reservations[reservationId];
      if (!r) throw new ReservationNotFoundError(reservationId);
      await this.releaseReservation(r);
      await saveState(this.paths.state, this.state);
    });
  }

  // ---------------------------------------------------------------- 读取

  async read(key: string): Promise<ReadResult> {
    // 仅在复制元数据与回写命中时间时短暂持锁，正文读取无锁 => 不被写入者阻塞
    const snapshot = await this.withGlobalLocked(async () => {
      const e = this.state.entries[key];
      return e ? { ...e } : null;
    });
    if (!snapshot) return { status: 'miss', key };

    let data: Buffer;
    try {
      const blobAbs = this.resolve(snapshot.blobPath);
      if (!existsSync(blobAbs)) throw new Error('正文文件缺失');
      data = await readFile(blobAbs);
      const actualHash = createHash('sha256').update(data).digest('hex');
      if (actualHash !== snapshot.sha256) {
        throw new Error(`正文校验和不符：期望 ${snapshot.sha256}，实际 ${actualHash}`);
      }
      if (data.length !== snapshot.size) {
        throw new Error(`正文长度不符：期望 ${snapshot.size}，实际 ${data.length}`);
      }
    } catch (err) {
      // 正文损坏：明确区分于 miss，保留条目不动，交由后续回收策略处理
      return { status: 'corrupt', key, reason: (err as Error).message, entry: toEntryInfo(snapshot) };
    }

    // 校验通过才算一次成功命中，回写 lastHitAt / hitCount
    const info = await this.withGlobalLocked(async () => {
      const e = this.state.entries[key];
      if (!e) return toEntryInfo(snapshot);
      e.lastHitAt = Date.now();
      e.hitCount += 1;
      await saveState(this.paths.state, this.state);
      return toEntryInfo(e);
    });
    return { status: 'hit', entry: info, data };
  }

  // ---------------------------------------------------------------- 统计 / 关闭

  async stats(): Promise<CacheStats> {
    return this.withGlobalLocked(async () => {
      const committedBytes = totalCommitted(this.state);
      const reservedBytes = totalReserved(this.state);
      return {
        capacityBytes: this.state.capacityBytes,
        committedBytes,
        reservedBytes,
        freeBytes: Math.max(0, this.state.capacityBytes - committedBytes - reservedBytes),
        entryCount: Object.keys(this.state.entries).length,
        reservationCount: Object.keys(this.state.reservations).length,
        sessionCount: Object.keys(this.state.sessions).length,
      };
    });
  }

  /**
   * 仅供工具/测试使用：定位某键的正文绝对路径与元数据，
   * 可用于注入正文损坏。
   */
  async locateEntry(key: string): Promise<{ entry: EntryInfo; blobAbs: string } | null> {
    return this.withGlobalLocked(async () => {
      const e = this.state.entries[key];
      if (!e) return null;
      return { entry: toEntryInfo(e), blobAbs: this.resolve(e.blobPath) };
    });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    await this.mutex.runExclusive(async () => {
      await this.globalLock.acquire();
      try {
        const fresh = await loadState(this.paths.state);
        if (fresh) this.state = fresh;
        const session = this.sessionIdInternal ? this.state.sessions[this.sessionIdInternal] : undefined;
        if (session) {
          for (const rid of [...session.reservationIds]) {
            const r = this.state.reservations[rid];
            if (r) await this.releaseReservation(r);
          }
          delete this.state.sessions[session.id];
          await rm(this.resolve(session.lockDir), { recursive: true, force: true });
          await saveState(this.paths.state, this.state);
        }
      } finally {
        await this.globalLock.release();
      }
    });
  }
}

// ---------------------------------------------------------------- 辅助函数

function toEntryInfo(e: CommittedEntry): EntryInfo {
  return {
    key: e.key,
    size: e.size,
    sha256: e.sha256,
    createdAt: e.createdAt,
    lastHitAt: e.lastHitAt,
    hitCount: e.hitCount,
  };
}

function totalCommitted(state: CacheState): number {
  let sum = 0;
  for (const e of Object.values(state.entries)) sum += e.size;
  return sum;
}

function totalReserved(state: CacheState): number {
  let sum = 0;
  for (const r of Object.values(state.reservations)) sum += r.grantedBytes;
  return sum;
}

/**
 * 挑选当前最应回收的一条产物：
 *  1. 从未成功命中的条目（之间按创建时间从早到晚）；
 *  2. 其余按上次成功命中时间从早到晚。
 * 没有条目时返回 null。
 */
function pickEvictionVictim(state: CacheState): CommittedEntry | null {
  let best: CommittedEntry | null = null;
  for (const e of Object.values(state.entries)) {
    if (!best || compareEvictionPriority(e, best) < 0) best = e;
  }
  return best;
}

/** 回收优先级比较：返回负数表示 a 应先于 b 被回收 */
function compareEvictionPriority(a: CommittedEntry, b: CommittedEntry): number {
  const aNever = a.lastHitAt === null;
  const bNever = b.lastHitAt === null;
  if (aNever !== bNever) return aNever ? -1 : 1;
  const aTime = a.lastHitAt ?? a.createdAt;
  const bTime = b.lastHitAt ?? b.createdAt;
  if (aTime !== bTime) return aTime - bTime;
  return a.createdAt - b.createdAt;
}

async function readDirSafe(dir: string): Promise<string[]> {
  try {
    return await readdir(dir);
  } catch {
    return [];
  }
}
