/**
 * 测试夹具：模拟一个独立构建进程。
 *
 * 由测试编排器以子进程方式启动，通过 stdin/stdout 的 JSON 行协议通信，
 * 从而真正验证“多进程”并发语义（独立 pid、可被 SIGKILL 强制结束）。
 *
 * 协议：
 *   请求  {"id":1,"cmd":"open","dir":"...","capacityBytes":1000}
 *   响应  {"id":1,"ok":true,"result":{...}}
 * 每条命令都带 id，响应原样带回；致命错误返回 {"id","ok":false,"error"}。
 */
import { createInterface } from 'node:readline';
import { BuildCache } from '../src/index.ts';

let cache: BuildCache | null = null;

interface Command {
  id: number;
  cmd: string;
  // 各命令的参数（宽松校验，夹具内部使用）
  [key: string]: unknown;
}

function send(payload: unknown): void {
  process.stdout.write(`${JSON.stringify(payload)}\n`);
}

async function handle(cmd: Command): Promise<unknown> {
  switch (cmd.cmd) {
    case 'open': {
      cache = await BuildCache.open({
        dir: String(cmd.dir),
        ...(typeof cmd.capacityBytes === 'number' ? { capacityBytes: cmd.capacityBytes } : {}),
      });
      return { sessionId: cache.sessionId };
    }
    case 'request': {
      return cache!.request(String(cmd.key), Number(cmd.bytes));
    }
    case 'write': {
      // data 为 base64，保证二进制安全
      const chunk = Buffer.from(String(cmd.data), 'base64');
      return cache!.write(String(cmd.reservationId), chunk);
    }
    case 'commit':
      return cache!.commit(String(cmd.reservationId));
    case 'rollback':
      await cache!.rollback(String(cmd.reservationId));
      return { rolledBack: true };
    case 'read': {
      const r = await cache!.read(String(cmd.key));
      if (r.status === 'hit') return { ...r, data: r.data.toString('base64') };
      return r;
    }
    case 'stats':
      return cache!.stats();
    case 'locate':
      return cache!.locateEntry(String(cmd.key));
    case 'corrupt': {
      // 测试专用：直接覆写正文制造损坏，绕过缓存自身的写入路径
      const located = await cache!.locateEntry(String(cmd.key));
      if (!located) return { corrupted: false, reason: 'entry not found' };
      const { writeFile } = await import('node:fs/promises');
      const payload = cmd.payload === undefined ? 'CORRUPTED-BYTES' : String(cmd.payload);
      await writeFile(located.blobAbs, payload, 'utf8');
      return { corrupted: true, blobAbs: located.blobAbs };
    }
    case 'sleep':
      await new Promise((r) => setTimeout(r, Number(cmd.ms ?? 100)));
      return { slept: Number(cmd.ms ?? 100) };
    case 'close':
      await cache!.close();
      cache = null;
      return { closed: true };
    default:
      throw new Error(`未知命令: ${cmd.cmd}`);
  }
}

const rl = createInterface({ input: process.stdin });
rl.on('line', async (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let cmd: Command;
  try {
    cmd = JSON.parse(trimmed) as Command;
  } catch (err) {
    send({ id: null, ok: false, error: `非法 JSON: ${(err as Error).message}` });
    return;
  }
  try {
    const result = await handle(cmd);
    send({ id: cmd.id, ok: true, result });
  } catch (err) {
    send({ id: cmd.id, ok: false, error: (err as Error).message, name: (err as Error).name });
  }
});
rl.on('close', () => {
  void (async () => {
    if (cache) await cache.close().catch(() => undefined);
    process.exit(0);
  })();
});

send({ id: 0, ok: true, event: 'ready', pid: process.pid });
