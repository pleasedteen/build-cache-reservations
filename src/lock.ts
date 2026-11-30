/**
 * 锁原语：
 *  - Mutex：同一 Node 进程内的异步互斥（多个缓存调用共享同一事件循环）；
 *  - DirectoryLock：跨进程互斥，基于“mkdir 原子创建 + 持有者信息 + 陈旧接管”。
 *
 * 缓存所有元数据变更（申请、写入、提交、回滚、回收、恢复）都在全局
 * DirectoryLock 保护下进行；读取只短暂持锁复制状态，随后无锁读正文，
 * 因此一个写入者暂停/长写不会阻塞其他进程读取已提交产物。
 *
 * 陈旧接管必须同时满足两个条件，避免抢走活进程手里的锁：
 *   1. 心跳（或锁目录）mtime 超过 staleMs 未刷新；
 *   2. owner.json 记录的持有者进程经 /proc 判定已死亡（无法探测时只看心跳）。
 */
import { mkdir, rm, writeFile, stat, readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { checkProcessLiveness, currentProcessStarttime } from './proc.ts';

/** 进程内异步互斥锁 */
export class Mutex {
  private chain: Promise<void> = Promise.resolve();

  /** 串行执行 fn，fn 抛出时锁照样释放 */
  async runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const previous = this.chain;
    let release!: () => void;
    this.chain = new Promise<void>((resolve) => {
      release = resolve;
    });
    try {
      await previous;
      return await fn();
    } finally {
      release();
    }
  }
}

export interface DirectoryLockOptions {
  /** 锁目录路径 */
  lockDir: string;
  /** 心跳超过该毫秒数未刷新且持有者死亡，才允许接管 */
  staleMs?: number;
  /** 最长等待时间（毫秒），超时抛错 */
  timeoutMs?: number;
}

interface OwnerInfo {
  token: string;
  pid: number;
  starttime: number | null;
  createdAt: number;
}

/**
 * 跨进程目录锁。
 * 锁目录内含 owner.json（持有者标识）与 heartbeat（心跳文件）。
 * mkdir 在目录已存在时原子失败，是 POSIX 上经典的无依赖互斥手段。
 */
export class DirectoryLock {
  private readonly lockDir: string;
  private readonly staleMs: number;
  private readonly timeoutMs: number;
  private readonly token = randomUUID();
  private held = false;

  constructor(opts: DirectoryLockOptions) {
    this.lockDir = opts.lockDir;
    this.staleMs = opts.staleMs ?? 10_000;
    this.timeoutMs = opts.timeoutMs ?? 30_000;
  }

  private ownerFile(): string {
    return `${this.lockDir}/owner.json`;
  }

  private heartbeatFile(): string {
    return `${this.lockDir}/heartbeat`;
  }

  /** 刷新心跳；仅持锁者调用有效 */
  async touch(): Promise<void> {
    if (!this.held) return;
    await writeFile(this.heartbeatFile(), String(Date.now()), 'utf8');
  }

  /**
   * 判断现有锁是否可接管。
   * 先看心跳是否超时，再核对持有者进程是否存活；两者都满足（死亡）才接管。
   */
  private async isStale(): Promise<boolean> {
    let ageMs: number;
    try {
      // 优先心跳文件 mtime；缺失时退化为锁目录 mtime
      try {
        ageMs = Date.now() - (await stat(this.heartbeatFile())).mtimeMs;
      } catch {
        ageMs = Date.now() - (await stat(this.lockDir)).mtimeMs;
      }
    } catch {
      // 锁目录本身都没了 => 不算陈旧（下一次 mkdir 会直接成功）
      return false;
    }
    if (ageMs <= this.staleMs) return false; // 心跳仍新鲜，绝不接管

    let owner: OwnerInfo | null = null;
    try {
      owner = JSON.parse(await readFile(this.ownerFile(), 'utf8')) as OwnerInfo;
    } catch {
      // owner.json 缺失/损坏：无法核对进程，保守起见再等一个 staleMs 周期
      return ageMs > this.staleMs * 2;
    }
    const liveness = checkProcessLiveness(owner.pid, owner.starttime);
    if (liveness === 'alive') return false; // 进程确定活着，只是操作耗时，继续等
    if (liveness === 'dead') return true; // 心跳超时且进程已死 => 接管
    // unknown（平台无法探测 /proc）：心跳超时即视为死亡
    return true;
  }

  /**
   * 获取锁。循环尝试 mkdir：
   *  - 成功 => 拿到锁；
   *  - 已存在且陈旧 => 接管（删除后重试）；
   *  - 已存在且新鲜/持有者存活 => 退避等待。
   */
  async acquire(): Promise<void> {
    const deadline = Date.now() + this.timeoutMs;
    let backoff = 20;
    while (true) {
      try {
        await mkdir(this.lockDir, { recursive: false });
        this.held = true;
        const owner: OwnerInfo = {
          token: this.token,
          pid: process.pid,
          starttime: currentProcessStarttime(),
          createdAt: Date.now(),
        };
        await writeFile(this.ownerFile(), JSON.stringify(owner), 'utf8');
        await this.touch();
        return;
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code;
        if (code !== 'EEXIST') throw err;
        if (await this.isStale()) {
          // 心跳超时且持有者进程已死亡；强制接管
          await rm(this.lockDir, { recursive: true, force: true });
          continue;
        }
        if (Date.now() >= deadline) {
          throw new Error(`获取锁超时: ${this.lockDir}`);
        }
        await new Promise((r) => setTimeout(r, backoff));
        backoff = Math.min(backoff * 2, 200);
      }
    }
  }

  /** 释放锁；非持有者（陈旧接管场景）不会误删别人的锁 */
  async release(): Promise<void> {
    if (!this.held) return;
    this.held = false;
    if (!existsSync(this.lockDir)) return;
    try {
      const owner = JSON.parse(await readFile(this.ownerFile(), 'utf8')) as OwnerInfo;
      if (owner.token !== this.token) return; // 锁已被别人接管
    } catch {
      // owner.json 读不出来时保守处理：不删，等陈旧机制接管
      return;
    }
    await rm(this.lockDir, { recursive: true, force: true });
  }
}
