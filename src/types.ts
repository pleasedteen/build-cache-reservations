/**
 * 对外公开的数据结构与接口定义。
 */

/** 一次按构建键申请额度的结果 */
export type RequestResult =
  | {
      status: 'granted';
      /** 暂存额度 id，后续 write / commit / rollback 都用它 */
      reservationId: string;
      /** 获批字节额度 */
      grantedBytes: number;
      /** 本次写入者会话 id（同一进程多次申请复用同一会话） */
      sessionId: string;
    }
  | {
      status: 'exists';
      /** 已占用该构建键的产物元数据 */
      entry: EntryInfo;
    }
  | {
      status: 'denied';
      /** 容量上限 */
      capacityBytes: number;
      /** 当前已提交正文占用 */
      committedBytes: number;
      /** 当前已承诺额度（含暂存） */
      reservedBytes: number;
      /** 本次申请字节数 */
      requestedBytes: number;
      /** 回收后最多可腾出的字节数（拒绝时仍不足以容纳申请） */
      reclaimableBytes: number;
      reason: string;
    };

/** 已提交产物的元数据 */
export interface EntryInfo {
  key: string;
  /** 正文实际字节数 */
  size: number;
  /** 正文 SHA-256（hex），读取时据此校验 */
  sha256: string;
  createdAt: number;
  /** 上次“校验通过的命中”时间；从未成功命中时为 null，回收优先级最高 */
  lastHitAt: number | null;
  /** 累计成功命中次数 */
  hitCount: number;
}

/** 按键读取的结果 */
export type ReadResult =
  | { status: 'hit'; entry: EntryInfo; data: Buffer }
  | { status: 'miss'; key: string }
  | {
      status: 'corrupt';
      key: string;
      /** 损坏细节（校验和不符 / 文件缺失等） */
      reason: string;
      entry: EntryInfo;
    };

/** 容量统计快照 */
export interface CacheStats {
  capacityBytes: number;
  committedBytes: number;
  reservedBytes: number;
  /** 容量中剩余可承诺的字节数 */
  freeBytes: number;
  entryCount: number;
  reservationCount: number;
  sessionCount: number;
}

/** 打开缓存的选项 */
export interface OpenOptions {
  /** 缓存根目录（不存在会创建） */
  dir: string;
  /** 容量上限，覆盖“仍持有的正文 + 已承诺额度”；仅首次初始化生效，默认 1 GiB */
  capacityBytes?: number;
  /**
   * 会话存活判定：锁目录心跳超过该毫秒数未刷新且进程不存在，视为写入者已死。
   * 默认 30000。
   */
  staleSessionMs?: number;
}

/** 构建程序直接使用的缓存接口 */
export interface IBuildCache {
  readonly sessionId: string;
  /** 按构建键申请字节额度 */
  request(key: string, bytes: number): Promise<RequestResult>;
  /** 分段写入暂存正文；可多次调用，累计不得超过额度 */
  write(reservationId: string, chunk: Buffer | string): Promise<{ writtenBytes: number }>;
  /**
   * 提交暂存产物。
   * - 成功：status=committed
   * - 键已被其他产物占用：保留原产物，status=exists，并自动释放本次额度
   */
  commit(reservationId: string): Promise<{ status: 'committed'; entry: EntryInfo } | {
    status: 'exists';
    entry: EntryInfo;
  }>;
  /** 放弃暂存并归还额度 */
  rollback(reservationId: string): Promise<void>;
  /** 按键读取，区分 hit / miss / corrupt */
  read(key: string): Promise<ReadResult>;
  /** 容量与占用快照 */
  stats(): Promise<CacheStats>;
  /** 关闭本进程会话，释放本进程全部未完成额度 */
  close(): Promise<void>;
}
