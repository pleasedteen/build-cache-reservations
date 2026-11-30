/**
 * 缓存元数据状态的持久化。
 *
 * 单一状态文件 state.json，写入采用“临时文件 + fsync + rename”原子替换，
 * 任何时刻读到的状态要么是上一版完整内容、要么是新版完整内容，不会出现半写。
 * 文件内嵌 SHA-256 校验和，重开时可识别损坏的状态文件。
 *
 * 正文与元数据分开存放：正文在 blobs/ 下按内容哈希寻址，暂存片段在 staging/ 下。
 */
import { open, rename, readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { dirname, join } from 'node:path';
import { CorruptStateError } from './errors.ts';

/** 已提交条目（一个构建键对应一条） */
export interface CommittedEntry {
  key: string;
  size: number;
  sha256: string;
  blobPath: string;
  createdAt: number;
  /** 从未成功命中为 null；回收时 null 的条目优先级最高 */
  lastHitAt: number | null;
  hitCount: number;
}

/** 一次已承诺的字节额度（暂存写入） */
export interface Reservation {
  id: string;
  key: string;
  sessionId: string;
  /** 申请并获批的额度 */
  grantedBytes: number;
  /** 目前已写入暂存的字节数（计入额度占用） */
  writtenBytes: number;
  /** 暂存片段相对缓存根的路径 */
  stagingPath: string;
  createdAt: number;
}

/** 写入者会话：一个构建进程打开一次缓存即一个会话 */
export interface SessionRec {
  id: string;
  pid: number;
  /** 进程启动时间（clock ticks），用于识别 pid 复用 */
  starttime: number | null;
  /** 锁目录相对路径 */
  lockDir: string;
  createdAt: number;
  reservationIds: string[];
}

export interface CacheState {
  version: 1;
  capacityBytes: number;
  entries: Record<string, CommittedEntry>;
  reservations: Record<string, Reservation>;
  sessions: Record<string, SessionRec>;
}

export const STATE_VERSION = 1 as const;

export function defaultState(capacityBytes: number): CacheState {
  return {
    version: STATE_VERSION,
    capacityBytes,
    entries: {},
    reservations: {},
    sessions: {},
  };
}

function checksumOf(payload: string): string {
  return createHash('sha256').update(payload).digest('hex');
}

/**
 * 原子保存状态：同目录临时文件 => fsync 文件 => rename => fsync 目录。
 * 文件名带随机后缀，避免多个进程同时写临时文件互相覆盖。
 */
export async function saveState(file: string, state: CacheState): Promise<void> {
  const payload = JSON.stringify(state);
  const envelope = JSON.stringify({ checksum: checksumOf(payload), payload });
  const tmp = join(dirname(file), `.state.${process.pid}.${Date.now()}.${Math.random().toString(36).slice(2)}.tmp`);
  const fh = await open(tmp, 'w');
  try {
    await fh.writeFile(envelope, 'utf8');
    await fh.sync();
  } finally {
    await fh.close();
  }
  await rename(tmp, file);
  // fsync 目录，保证 rename 落盘，崩溃后目录项一致
  await fsyncDirectory(dirname(file));
}

async function fsyncDirectory(dir: string): Promise<void> {
  try {
    const dh = await open(dir, 'r');
    try {
      await dh.sync();
    } finally {
      await dh.close();
    }
  } catch {
    // 某些平台不允许 fsync 目录，best-effort
  }
}

/** 读取状态；文件不存在返回 null；内容损坏抛 CorruptStateError */
export async function loadState(file: string): Promise<CacheState | null> {
  if (!existsSync(file)) return null;
  let envelope: { checksum?: unknown; payload?: unknown };
  try {
    envelope = JSON.parse(await readFile(file, 'utf8'));
  } catch (err) {
    throw new CorruptStateError(`状态文件不是合法 JSON: ${(err as Error).message}`);
  }
  if (typeof envelope.payload !== 'string' || typeof envelope.checksum !== 'string') {
    throw new CorruptStateError('状态文件结构非法（缺少 checksum/payload）');
  }
  if (checksumOf(envelope.payload) !== envelope.checksum) {
    throw new CorruptStateError('状态文件校验和不符，元数据已损坏');
  }
  let state: CacheState;
  try {
    state = JSON.parse(envelope.payload) as CacheState;
  } catch (err) {
    throw new CorruptStateError(`状态 payload 不是合法 JSON: ${(err as Error).message}`);
  }
  if (state.version !== STATE_VERSION || !state.entries || !state.reservations || !state.sessions) {
    throw new CorruptStateError(`不支持或非法的状态版本: ${String(state.version)}`);
  }
  return state;
}

/** 深拷贝状态，避免持锁返回后被调用方改写 */
export function cloneState(state: CacheState): CacheState {
  return JSON.parse(JSON.stringify(state)) as CacheState;
}
