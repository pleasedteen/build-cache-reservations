#!/usr/bin/env node
/**
 * 一条测试命令的入口：npm test
 *
 * 默认模式（compiled）：先用 tsc 编译到 dist/，再运行编译产物。
 * 测试中的每个 worker 都是 spawn 出来的独立 OS 进程，验证真实多进程语义。
 *
 * 可选 TEST_RUN_MODE=native：不编译，直接用 Node 的 TypeScript 类型擦除运行
 * （需要 Node >= 22.6；该模式下依赖 Node 的实验性 .ts 说明符解析）。
 *
 * 本脚本只负责计时与退出码；测试内置 70 秒看门狗，硬性要求 80 秒内出结果。
 */
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { rm } from 'node:fs/promises';

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, '..');
const mode = process.env.TEST_RUN_MODE ?? 'compiled';

const started = Date.now();

function run(cmd, args, env = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, {
      cwd: root,
      stdio: 'inherit',
      env: { ...process.env, ...env },
    });
    child.on('error', reject);
    child.on('exit', (code) => (code === 0 ? resolve(undefined) : reject(new Error(`${cmd} ${args.join(' ')} 退出码 ${code}`))));
  });
}

try {
  if (mode === 'native') {
    const [major, minor] = process.versions.node.split('.').map(Number);
    if (major < 22 || (major === 22 && minor < 6)) {
      throw new Error('native 模式需要 Node >= 22.6，请改用默认的 npm test（编译模式）');
    }
    console.log('== 原生 TS 测试（独立进程，类型擦除模式） ==');
    await run(process.execPath, ['--experimental-transform-types', join('tests', 'cache.test.ts')]);
  } else {
    console.log('== 1/2 编译 TypeScript -> dist/ ==');
    await rm(join(root, 'dist'), { recursive: true, force: true });
    await run('npx', ['tsc', '-p', 'tsconfig.json']);
    console.log('== 2/2 运行编译产物测试（独立进程） ==');
    await run(process.execPath, [join('dist', 'tests', 'cache.test.js')], { TEST_RUN_MODE: 'compiled' });
  }
  console.log(`\n总耗时 ${Date.now() - started} ms（限制 80s）`);
} catch (err) {
  console.error(`\n测试失败: ${err.message}`);
  process.exit(1);
}
