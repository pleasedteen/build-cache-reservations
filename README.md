# build-output-cache

多个构建进程共用的**本地持久化字节额度缓存**。构建进程开工前按构建键申请字节额度，
获批后分段写入暂存正文，提交成功后整份产物才对其他进程可见；容量不足时按策略回收；
写入者被强制结束后，下次打开缓存自动清理其未完成写入并归还额度。

- 语言：TypeScript（ESM，`strict`），运行时 Node.js >= 18.18
- 存储：**纯本地文件，零运行时依赖**（无需编译原生模块、无需数据库服务）
- 并发：跨进程目录锁（`mkdir` 原子创建）+ 进程内异步互斥；陈旧接管需同时满足
  “心跳超时”与“持有者进程经 /proc 判定死亡”，不会抢走活进程手里的锁
- 持久化：状态文件“临时文件 + fsync + rename”原子写，内嵌 SHA-256 校验和

## 安装

```bash
npm install        # 只安装 typescript / @types/node 两个开发依赖
```

## 一条测试命令

```bash
npm test
```

默认先用 `tsc` 编译到 `dist/`，再运行编译产物。测试全部在**独立子进程**中验证真实
多进程语义，覆盖：并发申请、写入暂停期间的读取、暂存不可读、同键提交竞争、
hit/miss/corrupt 三态、回收优先级、空间不足拒绝、SIGKILL 强制结束后的恢复。
内置 70 秒看门狗，正常约 3 秒完成，硬性要求 80 秒内输出结果。

不编译、直接用 Node 的 TypeScript 类型擦除运行（需要 Node >= 22.6）：

```bash
TEST_RUN_MODE=native npm test
```

源码相对导入统一写 `.ts` 说明符，配合 `rewriteRelativeImportExtensions`，
`tsc` 编译时自动改写为 `.js`，因此同一份源码两种运行模式都可用。

## 目录布局

```
src/
  index.ts      构建程序使用的唯一入口
  cache.ts      缓存状态机：申请/写入/提交/回滚/读取/回收/恢复
  lock.ts       跨进程目录锁 + 进程内互斥
  state.ts      状态持久化（原子写、校验和）
  proc.ts       /proc 进程存活检测（含 pid 复用识别）
  types.ts      公开接口与结果类型
  errors.ts     错误类型
tests/
  worker.ts     测试夹具：模拟独立构建进程（JSONL over stdin/stdout）
  cache.test.ts 测试编排器：拉起多个 worker 子进程并断言
scripts/
  run-tests.mjs 测试入口
```

缓存根目录运行时结构：

```
<cache-dir>/
  state.json              元数据单一事实来源（原子写 + 校验和）
  locks/global/           跨进程全局锁
  locks/sessions/<sid>/   每个写入者会话的锁目录与心跳
  staging/<rid>.part      暂存正文（提交前不可读）
  blobs/ab/cd/<sha256>    已提交正文，按内容哈希两级分片寻址
  tmp/                    提交时的临时落盘文件
```

## 初始化与使用

```ts
import { BuildCache } from './src/index.ts';

const cache = await BuildCache.open({
  dir: '/var/cache/build-outputs', // 目录不存在会自动创建
  capacityBytes: 2 * 1024 * 1024 * 1024, // 可选，默认 1 GiB
  // staleSessionMs: 30000,         // 可选，会话心跳超时
});

// 1. 开工前按构建键申请额度
const req = await cache.request('module:src/foo.ts:hash123', 4096);
if (req.status === 'exists') {
  // 该键已有已提交产物（在被回收前一直占用构建键）
  useExisting(req.entry);
} else if (req.status === 'denied') {
  // 空闲空间 + 可回收空间仍不足；原有条目全部保留
  fallbackToRebuild(req.reason);
} else {
  // 2. 获批后分段写入，累计正文不得超过额度
  const { reservationId } = req;
  await cache.write(reservationId, chunk1);
  await cache.write(reservationId, chunk2); // 超额度抛 QuotaExceededError

  // 3. 提交：成功后整份可见；同键竞争落败则返回 exists 并自动释放额度
  const committed = await cache.commit(reservationId);
  // committed.status === 'committed' | 'exists'
}

// 读取：明确区分 hit / miss / corrupt（正文损坏 ≠ 未命中）
const r = await cache.read('module:src/foo.ts:hash123');
if (r.status === 'hit') {
  // r.data: Buffer，已通过 SHA-256 校验；本次计为一次成功命中
  emit(r.data);
} else if (r.status === 'miss') {
  // 没有该键（暂存中的不可见）
} else if (r.status === 'corrupt') {
  // 元数据在但正文校验失败/缺失，r.reason 给出细节
}

// 主动放弃暂存并归还额度
// await cache.rollback(reservationId);

await cache.close(); // 释放本进程全部未完成额度与会话锁
```

### 容量与回收语义

- `capacityBytes` 覆盖**缓存仍持有的正文 + 已承诺额度**；暂存正文计入对应额度，
  元数据与存储引擎开销另计；提交成功后注销额度、改按正文实际大小计费。
- 键空闲且额度足够时，多个进程可对同一键并行生成（各自持有独立额度）。
- 提交时若键已被另一份产物占用：**保留原产物**，返回 `exists`，本次额度自动释放。
- 空间不足触发回收，顺序为：
  1. 从未成功命中的条目（按创建时间从早到晚）；
  2. 其余按上次成功命中时间从早到晚。
- 空闲空间加可回收空间仍不足时拒绝申请，**不删除任何原有条目**。
- 已承诺给存活写入者的额度不参与回收。

### 崩溃恢复语义

- 写入者被 SIGKILL / 断电后没有机会 `close()`：重开缓存时通过 `/proc/<pid>`
  （并比对进程启动时间以识别 pid 复用；无 `/proc` 时用心跳超时兜底）判定死亡会话，
  删除其暂存片段、注销额度、清理会话锁与 `tmp/` 残留。
- 存活写入者的额度原样保留，仍可正常提交；已提交条目与 `blobs/` 正文完全不触碰，
  重开只处理待收尾的写入与回收。

## 类型编译

```bash
npm run typecheck   # 仅类型检查
npm run build       # 输出到 dist/（含 .d.ts）
```
