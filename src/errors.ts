/**
 * 缓存对外抛出的错误类型。
 * 正常业务结果（命中 / 未命中 / 损坏 / 拒绝）通过返回值表达，
 * 只有真正的误用或 I/O 故障才抛异常。
 */
export class CacheError extends Error {}

/** 缓存已关闭后继续使用 */
export class CacheClosedError extends CacheError {
  override readonly name = 'CacheClosedError';
  constructor(message = '缓存已关闭') {
    super(message);
  }
}

/** 额度或会话不存在、已被回收 / 已提交 / 已回滚 */
export class ReservationNotFoundError extends CacheError {
  override readonly name = 'ReservationNotFoundError';
  constructor(reservationId: string) {
    super(`暂存额度不存在或已终结: ${reservationId}`);
  }
}

/** 写入分段超出申请到的字节额度 */
export class QuotaExceededError extends CacheError {
  override readonly name = 'QuotaExceededError';
  constructor(
    public readonly reservationId: string,
    public readonly granted: number,
    public readonly attemptedTotal: number,
  ) {
    super(
      `写入累计 ${attemptedTotal} 字节，超过额度 ${granted} 字节（reservation=${reservationId}）`,
    );
  }
}

/** 损坏缓存目录的状态文件（校验和不符或 JSON 非法） */
export class CorruptStateError extends CacheError {
  override readonly name = 'CorruptStateError';
}
