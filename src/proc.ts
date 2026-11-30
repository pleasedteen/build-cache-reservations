/**
 * 进程存活检测。
 *
 * 强制结束（SIGKILL、断电、机器重启）的写入者没有机会执行 close()，
 * 重开缓存时需要判定锁目录的持有者是否还活着：
 *   1. Linux 下优先查 /proc/<pid>，并校验 /proc/<pid>/stat 的进程创建时间，
 *      避免 pid 被复用导致误判；
 *   2. 非 Linux 或 /proc 不可用时，退化为只看心跳 mtime（由调用方配合）。
 */
import { accessSync, readFileSync } from 'node:fs';

/** 读取 /proc/<pid>/stat 的第 22 列：进程启动时刻（单位：clock ticks，自 boot 起） */
function readStarttime(pid: number): number | null {
  try {
    const raw = readFileSync(`/proc/${pid}/stat`, 'utf8');
    // comm 字段可能含空格和括号，取最后一个 ')' 之后的部分
    const afterComm = raw.slice(raw.lastIndexOf(')') + 2).split(' ');
    // ')' 之后第一个字段是 state（索引 0），starttime 是原第 22 列 => 索引 19
    const value = afterComm[19];
    const ticks = value === undefined ? NaN : Number(value);
    return Number.isFinite(ticks) ? ticks : null;
  } catch {
    return null;
  }
}

/**
 * 进程存活检测结果：
 *  - alive/dead：/proc 给出的确定性结论（dead 是终局，不再用心跳兜底）；
 *  - unknown：当前平台无法用 /proc 探测，交由调用方按心跳超时判断。
 */
export type Liveness = 'alive' | 'dead' | 'unknown';

export function checkProcessLiveness(pid: number, starttime: number | null): Liveness {
  if (process.platform !== 'linux') return 'unknown';
  let exists: boolean;
  try {
    accessSync(`/proc/${pid}`);
    exists = true;
  } catch {
    return 'dead'; // /proc/<pid> 消失 => 进程确定已终止
  }
  if (starttime === null) return 'alive'; // pid 存在，无法进一步核对
  const current = readStarttime(pid);
  if (current === null) return 'alive';
  // 同一 pid 但启动时间不同 => 原进程已死，pid 被复用
  return current === starttime ? 'alive' : 'dead';
}

/** 布尔版兼容封装：unknown 也按 false 处理，调用方需自行兜底时请用 checkProcessLiveness */
export function isProcessAlive(pid: number, starttime: number | null): boolean {
  return checkProcessLiveness(pid, starttime) === 'alive';
}

/** 当前进程的启动时间（clock ticks），写入锁信息，供将来比对 pid 复用 */
export function currentProcessStarttime(): number | null {
  return readStarttime(process.pid);
}
