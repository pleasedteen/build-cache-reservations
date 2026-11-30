/**
 * 缓存集成测试编排器。
 *
 * 所有缓存操作都在“独立子进程”（tests/worker.ts）中执行，本文件只负责拉起、
 * 发号施令与断言，因此验证的是真实的多进程并发、跨进程锁与强制结束恢复，
 * 而非同一事件循环里的模拟。
 *
 * 覆盖场景：
 *   A. 并发申请：同键并行申请、写入者暂停不阻塞他人、暂存不可读、同键提交竞争
 *   B. 读取三态：hit / miss / corrupt
 *   C. 回收：从未命中优先 + 最久未命中次之 + 空间不足拒绝且保留原条目
 *   D. 强制结束恢复：SIGKILL 后重开自动归还额度，存活写入者与已提交产物不受影响
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

const WATCHDOG_MS = 70_000;
const watchdog = setTimeout(() => {
  console.error('❌ 测试看门狗超时（70s），强制失败');
  process.exit(1);
}, WATCHDOG_MS);
watchdog.unref();

const workerUrl = new URL('./worker.ts', import.meta.url);
const workerFile = fileURLToPath(workerUrl);

let passed = 0;
const failures: string[] = [];

async function test(name: string, fn: () => Promise<void>): Promise<void> {
  process.stdout.write(`▶ ${name} ... `);
  const started = Date.now();
  try {
    await fn();
    passed += 1;
    console.log(`✅ 通过 (${Date.now() - started} ms)`);
  } catch (err) {
    failures.push(name);
    console.log(`❌ 失败`);
    console.log(`   ${(err as Error).stack?.split('\n').slice(0, 4).join('\n   ') ?? String(err)}`);
  }
}

/** 一个独立的 worker 子进程 */
class Worker {
  private readonly child: ChildProcess;
  private nextId = 1;
  private readonly pending = new Map<number, { resolve: (v: unknown) => void; reject: (e: Error) => void }>();
  private readonly eventWaiters = new Map<string, Array<(v: unknown) => void>>();
  private stdoutBuffer = '';
  private dead = false;
  private exitCode: number | null = null;
  private exitSignal: NodeJS.Signals | null = null;
  private ready: Promise<unknown>;

  private constructor(child: ChildProcess) {
    this.child = child;
    child.stdout!.setEncoding('utf8');
    child.stdout!.on('data', (chunk: string) => this.onStdout(chunk));
    child.on('exit', (code, signal) => {
      this.dead = true;
      this.exitCode = code;
      this.exitSignal = signal;
      for (const { reject } of this.pending.values()) {
        reject(new Error(`worker 已退出（code=${String(code)} signal=${String(signal)}）`));
      }
      this.pending.clear();
    });
    this.ready = this.waitEvent('ready');
  }

  static async start(cacheDir: string, capacityBytes?: number): Promise<Worker> {
    const ext = process.env.TEST_RUN_MODE === 'compiled' ? '.js' : '.ts';
    const file = workerFile.replace(/\.ts$/, ext);
    const args = process.env.TEST_RUN_MODE === 'compiled' ? [file] : ['--experimental-transform-types', file];
    const child = spawn(process.execPath, args, {
      stdio: ['pipe', 'pipe', 'inherit'],
      env: process.env,
    });
    const w = new Worker(child);
    await w.ready;
    await w.call({ cmd: 'open', dir: cacheDir, capacityBytes });
    return w;
  }

  /** 等待 worker 协议层就绪事件；事件已过时也能立即兑现 */
  private waitEvent(event: string): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`等待事件 ${event} 超时`)), 10_000);
      const queue = this.eventWaiters.get(event) ?? [];
      queue.push((v) => {
        clearTimeout(timer);
        resolve(v);
      });
      this.eventWaiters.set(event, queue);
    });
  }

  private onStdout(chunk: string): void {
    this.stdoutBuffer += chunk;
    let idx: number;
    while ((idx = this.stdoutBuffer.indexOf('\n')) >= 0) {
      const line = this.stdoutBuffer.slice(0, idx).trim();
      this.stdoutBuffer = this.stdoutBuffer.slice(idx + 1);
      if (!line) continue;
      let msg: { id?: number; ok?: boolean; result?: unknown; error?: string; event?: string };
      try {
        msg = JSON.parse(line);
      } catch {
        continue;
      }
      if (msg.event) {
        const queue = this.eventWaiters.get(msg.event);
        if (queue) {
          for (const waiter of queue.splice(0)) waiter(msg);
          this.eventWaiters.delete(msg.event);
        }
        continue;
      }
      if (msg.id === undefined || msg.id === 0) continue;
      const p = this.pending.get(msg.id);
      if (!p) continue;
      this.pending.delete(msg.id);
      if (msg.ok) p.resolve(msg.result);
      else p.reject(new Error(msg.error ?? 'worker 未知错误'));
    }
  }

  call(cmd: Record<string, unknown>): Promise<unknown> {
    if (this.dead) return Promise.reject(new Error('worker 已退出'));
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`命令 ${String(cmd.cmd)} 超时`));
      }, 15_000);
      this.pending.set(id, {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          reject(e);
        },
      });
      this.child.stdin!.write(`${JSON.stringify({ id, ...cmd })}\n`);
    });
  }

  /** 强制结束（SIGKILL），模拟构建进程被 kill -9 / 机器断电 */
  kill(): void {
    this.child.kill('SIGKILL');
  }

  async gracefulClose(): Promise<void> {
    if (this.dead) return;
    await this.call({ cmd: 'close' });
    this.child.stdin!.end();
    await new Promise((r) => this.child.on('exit', r));
  }

  get isDead(): boolean {
    return this.dead;
  }

  get exitInfo(): string {
    return `code=${String(this.exitCode)} signal=${String(this.exitSignal)}`;
  }
}

// 便捷封装
interface Granted {
  status: 'granted';
  reservationId: string;
  grantedBytes: number;
  sessionId: string;
}
const asGranted = (v: unknown): Granted => v as Granted;
const b64 = (s: string): string => Buffer.from(s, 'utf8').toString('base64');
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------- 测试主体

async function main(): Promise<void> {
  const fixtureRoot = await mkdtemp(join(tmpdir(), 'build-cache-test-'));
  console.log(`测试夹具目录: ${fixtureRoot}\n`);

  try {
    // ---------- A1. 并发申请：键空闲时多进程可并行获批，互不阻塞 ----------
    await test('A1 并发申请：三个进程同时申请同一空闲键，均获批且额度独立', async () => {
      const dir = join(fixtureRoot, 'a1');
      const [w1, w2, w3] = await Promise.all([
        Worker.start(dir, 10_000),
        Worker.start(dir, 10_000),
        Worker.start(dir, 10_000),
      ]);
      const [r1, r2, r3] = await Promise.all([
        w1.call({ cmd: 'request', key: 'k', bytes: 100 }),
        w2.call({ cmd: 'request', key: 'k', bytes: 100 }),
        w3.call({ cmd: 'request', key: 'k', bytes: 100 }),
      ]);
      for (const r of [r1, r2, r3]) assert.equal(asGranted(r).status, 'granted');
      const ids = new Set([r1, r2, r3].map((r) => asGranted(r).reservationId));
      assert.equal(ids.size, 3, '三个额度 id 必须互不相同');
      const stats = (await w1.call({ cmd: 'stats' })) as { reservedBytes: number; sessionCount: number };
      assert.equal(stats.reservedBytes, 300);
      assert.equal(stats.sessionCount, 3);
      await Promise.all([w1.gracefulClose(), w2.gracefulClose(), w3.gracefulClose()]);
    });

    // ---------- A2. 写入者暂停不阻塞读取，且暂存正文不可读 ----------
    await test('A2 写入者暂停期间：他人可读已提交产物，未提交暂存不可读', async () => {
      const dir = join(fixtureRoot, 'a2');
      const writer = await Worker.start(dir, 10_000);
      const reader = await Worker.start(dir, 10_000);

      // 先提交一份产物
      const g = asGranted(await writer.call({ cmd: 'request', key: 'committed', bytes: 200 }));
      await writer.call({ cmd: 'write', reservationId: g.reservationId, data: b64('hello-body') });
      const c = (await writer.call({ cmd: 'commit', reservationId: g.reservationId })) as { status: string };
      assert.equal(c.status, 'committed');

      // writer 再开一个分段写入，写一半“暂停”（不提交，保持会话存活）
      const staging = asGranted(await writer.call({ cmd: 'request', key: 'staging-key', bytes: 300 }));
      await writer.call({ cmd: 'write', reservationId: staging.reservationId, data: b64('half') });

      // reader 同时活动：命中已提交产物；暂存键对外表现为 miss
      const hit = (await reader.call({ cmd: 'read', key: 'committed' })) as { status: string; data?: string };
      assert.equal(hit.status, 'hit');
      assert.equal(hit.data, b64('hello-body'));
      const miss = (await reader.call({ cmd: 'read', key: 'staging-key' })) as { status: string };
      assert.equal(miss.status, 'miss');

      // 累计写入超限要被拒
      await assert.rejects(
        writer.call({ cmd: 'write', reservationId: staging.reservationId, data: b64('x'.repeat(301)) }),
        /超过额度/,
      );

      await Promise.all([writer.gracefulClose(), reader.gracefulClose()]);
    });

    // ---------- A3. 已提交键的申请直接返回 exists ----------
    await test('A3 对已占用键的申请直接返回 exists', async () => {
      const dir = join(fixtureRoot, 'a3');
      const w1 = await Worker.start(dir, 10_000);
      const w2 = await Worker.start(dir, 10_000);
      const g = asGranted(await w1.call({ cmd: 'request', key: 'k', bytes: 50 }));
      await w1.call({ cmd: 'write', reservationId: g.reservationId, data: b64('abc') });
      await w1.call({ cmd: 'commit', reservationId: g.reservationId });

      const r = (await w2.call({ cmd: 'request', key: 'k', bytes: 9999 })) as { status: string; entry?: { size: number } };
      assert.equal(r.status, 'exists');
      assert.equal(r.entry?.size, 3);
      const stats = (await w2.call({ cmd: 'stats' })) as { reservedBytes: number };
      assert.equal(stats.reservedBytes, 0, 'exists 不应产生任何额度占用');
      await Promise.all([w1.gracefulClose(), w2.gracefulClose()]);
    });

    // ---------- A4. 同键并行生成后的提交竞争：先到先得，后者 exists 且释放额度 ----------
    await test('A4 同键并行提交：保留先提交产物，后者返回 exists 且额度被释放', async () => {
      const dir = join(fixtureRoot, 'a4');
      const w1 = await Worker.start(dir, 10_000);
      const w2 = await Worker.start(dir, 10_000);
      const g1 = asGranted(await w1.call({ cmd: 'request', key: 'race', bytes: 100 }));
      const g2 = asGranted(await w2.call({ cmd: 'request', key: 'race', bytes: 100 }));
      await w1.call({ cmd: 'write', reservationId: g1.reservationId, data: b64('first-wins') });
      await w2.call({ cmd: 'write', reservationId: g2.reservationId, data: b64('second-loses') });

      const c1 = (await w1.call({ cmd: 'commit', reservationId: g1.reservationId })) as { status: string };
      assert.equal(c1.status, 'committed');
      const c2 = (await w2.call({ cmd: 'commit', reservationId: g2.reservationId })) as {
        status: string;
        entry?: { size: number };
      };
      assert.equal(c2.status, 'exists');
      assert.equal(c2.entry?.size, 'first-wins'.length);

      const read = (await w1.call({ cmd: 'read', key: 'race' })) as { status: string; data?: string };
      assert.equal(read.status, 'hit');
      assert.equal(read.data, b64('first-wins'));
      const stats = (await w1.call({ cmd: 'stats' })) as { reservedBytes: number; entryCount: number };
      assert.equal(stats.reservedBytes, 0, '落败者额度必须释放');
      assert.equal(stats.entryCount, 1);
      await Promise.all([w1.gracefulClose(), w2.gracefulClose()]);
    });

    // ---------- B. 读取三态：hit / miss / corrupt ----------
    await test('B 读取区分 hit / miss / 正文损坏 corrupt', async () => {
      const dir = join(fixtureRoot, 'b');
      const w = await Worker.start(dir, 10_000);
      const g = asGranted(await w.call({ cmd: 'request', key: 'good', bytes: 100 }));
      await w.call({ cmd: 'write', reservationId: g.reservationId, data: b64('payload-xyz') });
      await w.call({ cmd: 'commit', reservationId: g.reservationId });

      const hit = (await w.call({ cmd: 'read', key: 'good' })) as { status: string; entry?: { hitCount: number } };
      assert.equal(hit.status, 'hit');
      assert.equal(hit.entry?.hitCount, 1);
      const miss = (await w.call({ cmd: 'read', key: 'no-such-key' })) as { status: string };
      assert.equal(miss.status, 'miss');

      await w.call({ cmd: 'corrupt', key: 'good' });
      const corrupt = (await w.call({ cmd: 'read', key: 'good' })) as { status: string; reason?: string };
      assert.equal(corrupt.status, 'corrupt');
      assert.match(corrupt.reason ?? '', /校验和|缺失/);
      // 损坏不计入成功命中
      const located = (await w.call({ cmd: 'locate', key: 'good' })) as { entry: { hitCount: number } };
      assert.equal(located.entry.hitCount, 1);
      await w.gracefulClose();
    });

    // ---------- C1. 回收优先级 ----------
    await test('C1 回收：先淘汰从未命中条目，再按上次命中时间从早到晚淘汰', async () => {
      // 容量 1000；四条产物各 100 字节，提交后共占用 400，留出 600 自由空间，
      // 保证前置写入阶段不发生任何隐式回收，回收只由后续显式申请触发。
      const dir = join(fixtureRoot, 'c1');
      const w = await Worker.start(dir, 1000);
      const put = async (key: string, body: string): Promise<void> => {
        const g = asGranted(await w.call({ cmd: 'request', key, bytes: body.length }));
        await w.call({ cmd: 'write', reservationId: g.reservationId, data: b64(body) });
        await w.call({ cmd: 'commit', reservationId: g.reservationId });
      };
      await put('never-1', 'a'.repeat(100)); // 从未命中，创建最早
      await sleep(10);
      await put('never-2', 'b'.repeat(100)); // 从未命中
      await sleep(10);
      await put('hit-old', 'c'.repeat(100));
      await sleep(10);
      await put('hit-new', 'd'.repeat(100));
      await w.call({ cmd: 'read', key: 'hit-old' });
      await sleep(40);
      await w.call({ cmd: 'read', key: 'hit-new' }); // hit-new 的 lastHitAt 更新

      // 用 locate 检查条目存活（只读元数据、不计命中，避免污染回收顺序）
      const exists = async (key: string): Promise<boolean> =>
        (await w.call({ cmd: 'locate', key })) !== null;

      // 申请 650：自由 600 不够，需回收至少 50 => 最优先淘汰 never-1
      const g = asGranted(await w.call({ cmd: 'request', key: 'new', bytes: 650 }));
      assert.equal(g.status, 'granted');
      assert.equal(await exists('never-1'), false, '从未命中且最早创建的条目应最先被回收');
      assert.equal(await exists('never-2'), true, '另一条从未命中条目应保留');
      // 回滚后 650 额度归还，已提交占用回到 300
      await w.call({ cmd: 'rollback', reservationId: g.reservationId });

      // 再申请 800：自由 700 不够，需要再回收 => never-2 先于命中条目
      const g2 = asGranted(await w.call({ cmd: 'request', key: 'big', bytes: 800 }));
      assert.equal(g2.status, 'granted');
      assert.equal(await exists('never-2'), false, '剩余的从未命中条目应先于任何命中条目被回收');
      assert.equal(await exists('hit-old'), true, '尚未轮到命中条目被回收');
      await w.call({ cmd: 'rollback', reservationId: g2.reservationId });

      // 最后一轮：只留两条命中条目（各 100，自由空间 800），申请 850 只需再腾 50 =>
      // 恰好淘汰最久未成功命中的 hit-old，最近命中的 hit-new 留存
      const g3 = asGranted(await w.call({ cmd: 'request', key: 'last', bytes: 850 }));
      assert.equal(g3.status, 'granted');
      assert.equal(await exists('hit-old'), false, '最久未成功命中的条目应先于最近命中的被回收');
      assert.equal(await exists('hit-new'), true, '最近命中的条目应保留到最后');
      // 最终再用 read 验证留存条目数据完好
      const kept = (await w.call({ cmd: 'read', key: 'hit-new' })) as { status: string; data?: string };
      assert.equal(kept.status, 'hit');
      assert.equal(kept.data, b64('d'.repeat(100)));
      await w.call({ cmd: 'rollback', reservationId: g3.reservationId });
      await w.gracefulClose();
    });

    // ---------- C3. 空间不足拒绝申请并保留原有条目 ----------
    await test('C2 空闲+可回收空间仍不足时拒绝申请，原有条目全部保留', async () => {
      const dir = join(fixtureRoot, 'c2');
      const w = await Worker.start(dir, 400);
      const put = async (key: string, body: string): Promise<void> => {
        const g = asGranted(await w.call({ cmd: 'request', key, bytes: body.length }));
        await w.call({ cmd: 'write', reservationId: g.reservationId, data: b64(body) });
        await w.call({ cmd: 'commit', reservationId: g.reservationId });
      };
      await put('keep-1', 'x'.repeat(150));
      await put('keep-2', 'y'.repeat(150));

      const denied = (await w.call({ cmd: 'request', key: 'too-big', bytes: 401 })) as {
        status: string;
        reclaimableBytes: number;
      };
      assert.equal(denied.status, 'denied');
      assert.equal(denied.reclaimableBytes, 300);
      const stats = (await w.call({ cmd: 'stats' })) as { committedBytes: number; entryCount: number };
      assert.equal(stats.committedBytes, 300);
      assert.equal(stats.entryCount, 2, '拒绝回收时不得删除任何原有条目');
      for (const key of ['keep-1', 'keep-2']) {
        const rr = (await w.call({ cmd: 'read', key })) as { status: string };
        assert.equal(rr.status, 'hit');
      }
      await w.gracefulClose();
    });

    // ---------- D. 强制结束后的恢复 ----------
    await test('D SIGKILL 写入者后重开：自动清理未完成写入并归还额度，存活者与产物不受影响', async () => {
      const dir = join(fixtureRoot, 'd');
      const victim = await Worker.start(dir, 10_000);
      const survivor = await Worker.start(dir, 10_000);

      // victim 拿到额度、写了一半暂存，随后被 SIGKILL（无 close 机会）
      const gv = asGranted(await victim.call({ cmd: 'request', key: 'victim-key', bytes: 500 }));
      await victim.call({ cmd: 'write', reservationId: gv.reservationId, data: b64('partial') });
      const before = (await survivor.call({ cmd: 'stats' })) as { reservedBytes: number };
      assert.equal(before.reservedBytes, 500);
      victim.kill();
      await sleep(150);
      assert.equal(victim.isDead, true, `victim 应已被 SIGKILL 杀死（${victim.exitInfo}）`);

      // survivor 在事故前后始终存活：它的额度与已确认产物必须完好
      const gs = asGranted(await survivor.call({ cmd: 'request', key: 'survivor-key', bytes: 300 }));
      await survivor.call({ cmd: 'write', reservationId: gs.reservationId, data: b64('surviving') });
      const cs = (await survivor.call({ cmd: 'commit', reservationId: gs.reservationId })) as { status: string };
      assert.equal(cs.status, 'committed');

      // 新进程重开同一缓存 => 触发自动收尾
      const recoverer = await Worker.start(dir, 10_000);
      const after = (await recoverer.call({ cmd: 'stats' })) as {
        reservedBytes: number;
        sessionCount: number;
        entryCount: number;
      };
      assert.equal(after.reservedBytes, 0, '死亡写入者的额度必须被归还');
      assert.equal(after.sessionCount, 2, '只保留存活会话与新恢复会话');
      assert.equal(after.entryCount, 1);

      // 未提交暂存对外不可见
      const victimRead = (await recoverer.call({ cmd: 'read', key: 'victim-key' })) as { status: string };
      assert.equal(victimRead.status, 'miss');
      // 留存的已确认产物正常读取
      const kept = (await recoverer.call({ cmd: 'read', key: 'survivor-key' })) as {
        status: string;
        data?: string;
      };
      assert.equal(kept.status, 'hit');
      assert.equal(kept.data, b64('surviving'));

      // 恢复后缓存功能正常：victim 键已空闲，可重新申请并提交
      const g2 = asGranted(await recoverer.call({ cmd: 'request', key: 'victim-key', bytes: 100 }));
      await recoverer.call({ cmd: 'write', reservationId: g2.reservationId, data: b64('reborn') });
      const c2 = (await recoverer.call({ cmd: 'commit', reservationId: g2.reservationId })) as { status: string };
      assert.equal(c2.status, 'committed');

      await Promise.all([survivor.gracefulClose(), recoverer.gracefulClose()]);
    });
  } finally {
    await rm(fixtureRoot, { recursive: true, force: true });
  }

  clearTimeout(watchdog);
  console.log(`\n结果：${passed} 个通过，${failures.length} 个失败`);
  if (failures.length > 0) {
    console.log(`失败场景: ${failures.join(', ')}`);
    process.exit(1);
  }
  console.log('🎉 全部测试通过');
  process.exit(0);
}

main().catch((err) => {
  console.error('测试编排器崩溃:', err);
  process.exit(1);
});
