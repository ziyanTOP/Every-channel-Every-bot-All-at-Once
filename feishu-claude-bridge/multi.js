#!/usr/bin/env node
/**
 * 多实例守护：按 projects.json 为每个项目起一个独立的 bridge 进程
 *
 * - 每个实例 = 一个飞书应用 + 一个项目目录。
 *   ⚠️ 不同实例必须用不同的 FEISHU_APP_ID/SECRET——同一应用开多条 WS
 *   连接会被飞书分流事件，导致绑定/审批状态错乱。
 * - 实例配置里的任意键都会作为环境变量注入 bridge.js（name 除外），
 *   未配置的键回落到 .env / 默认值。
 * - 崩溃自动重启（3s 起指数退避，封顶 60s）；日志行统一加 [实例名] 前缀。
 *
 * 用法：node multi.js [projects.json 路径]
 *      或 PROJECTS_FILE=/path/to.json node multi.js
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FILE = process.argv[2] || process.env.PROJECTS_FILE || path.join(__dirname, 'projects.json');
const PID_FILE = path.join(__dirname, 'multi.pid');

// 守护进程自身防重复启动
try {
  const other = parseInt(fs.readFileSync(PID_FILE, 'utf8').trim(), 10);
  if (other && other !== process.pid) {
    process.kill(other, 0);
    console.error(`[FATAL] multi 守护已在运行（pid=${other}）。先停掉：npm run stop:multi:bg`);
    process.exit(1);
  }
} catch { /* 无 pid 文件或进程已死 */ }
fs.writeFileSync(PID_FILE, String(process.pid));

let configs;
try {
  configs = JSON.parse(fs.readFileSync(FILE, 'utf8'));
} catch (e) {
  console.error(`[FATAL] 读不到配置 ${FILE}：${e.message}\n        参考 projects.example.json 复制一份 projects.json`);
  cleanupExit(1);
}
if (!Array.isArray(configs) || !configs.length) {
  console.error('[FATAL] projects.json 必须是非空数组');
  cleanupExit(1);
}

const instances = new Map();   // name -> { cfg, proc, backoff, restarts, stopped, timer }

function prefixPipe(stream, name) {
  let buf = '';
  stream.setEncoding('utf8');
  stream.on('data', (d) => {
    buf += d;
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      console.log(`[${name}] ${buf.slice(0, i)}`);
      buf = buf.slice(i + 1);
    }
  });
  stream.on('end', () => { if (buf.trim()) console.log(`[${name}] ${buf}`); });
}

function start(st) {
  const env = { ...process.env, INSTANCE_NAME: st.name };
  for (const [k, v] of Object.entries(st.cfg)) {
    if (k !== 'name' && (typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean')) {
      env[k] = String(v);
    }
  }
  st.proc = spawn(process.execPath, [path.join(__dirname, 'bridge.js')], { cwd: __dirname, env });
  prefixPipe(st.proc.stdout, st.name);
  prefixPipe(st.proc.stderr, st.name);
  st.proc.on('exit', (code, sig) => {
    st.proc = null;
    if (st.stopped) return;
    st.restarts++;
    console.error(`[${st.name}] 进程退出 code=${code} sig=${sig} → ${st.backoff / 1000}s 后重启（累计第 ${st.restarts} 次）`);
    st.timer = setTimeout(() => {
      st.backoff = Math.min(st.backoff * 2, 60000);
      start(st);
    }, st.backoff);
  });
  console.log(`[${st.name}] 已启动 pid=${st.proc.pid} project=${env.CLAUDE_PROJECT_DIR || process.cwd()}`);
}

function cleanupExit(code) {
  try { fs.rmSync(PID_FILE, { force: true }); } catch { /* ignore */ }
  process.exit(code);
}

for (const cfg of configs) {
  const name = String(cfg?.name || '').trim().replace(/[^\w.-]/g, '_');
  if (!name) { console.error('[FATAL] 每个配置项必须有 name'); cleanupExit(1); }
  if (instances.has(name)) { console.error(`[FATAL] name 重复：${name}`); cleanupExit(1); }
  if (!cfg.FEISHU_APP_ID || !cfg.FEISHU_APP_SECRET) {
    console.error(`[FATAL] 实例 ${name} 缺 FEISHU_APP_ID/FEISHU_APP_SECRET（每个实例需各自的飞书应用）`);
    cleanupExit(1);
  }
  instances.set(name, { name, cfg, proc: null, backoff: 3000, restarts: 0, stopped: false, timer: null });
  start(instances.get(name));
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    console.log(`[multi] 收到 ${sig}，停止 ${instances.size} 个实例`);
    for (const st of instances.values()) {
      st.stopped = true;
      clearTimeout(st.timer);
      st.proc?.kill('SIGTERM');
    }
    setTimeout(() => cleanupExit(0), 1500);
  });
}
