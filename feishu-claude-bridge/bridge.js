#!/usr/bin/env node
/**
 * Feishu <-> Claude Code (ACP) Bridge
 *
 * 通道层直接用官方 SDK 1.77 内置的高层 LarkChannel（createLarkChannel）：
 *  - WS 长连接自动重连；事件去重、按 chat 排队内置
 *  - stream() 走 CardKit 卡片实体 + stream_text，官方"打字机"流式（inline 卡片不可 update，自己 PATCH 会 400）
 *  - addReaction/updateCard/send 的正确 API 封装（含分块、元素超限自动换卡）
 *  - 群聊 @门控、_user_N 清理、p2p 按发送者 / group 按 chat 的会话隔离、文件外发白名单
 *
 * ACP 侧借鉴 Zed claude-code-acp 官方示例：
 *  - 每个飞书会话一个 claude-code-acp 子进程（崩溃隔离）
 *  - 只 session/load 连接本机已有会话（/attach 绑定），永不新建
 *  - session/request_permission -> 飞书卡片按钮审批
 *  - session/update -> 流式文本（默认静默工具过程，只出最终消息）
 */

import * as Lark from '@larksuiteoapi/node-sdk';
import { createLarkChannel } from '@larksuiteoapi/node-sdk';
import * as acp from '@agentclientprotocol/sdk';
import { spawn } from 'node:child_process';
import { Writable, Readable } from 'node:stream';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

// ─── .env 加载（无依赖，不覆盖已有环境变量） ──────────────────────────
loadDotEnvIfPresent();
function loadDotEnvIfPresent() {
  for (const p of [path.resolve(process.cwd(), '.env'), path.join(__dirname, '.env')]) {
    try {
      if (!fs.existsSync(p)) continue;
      for (const line of fs.readFileSync(p, 'utf8').split(/\r?\n/)) {
        const s = line.trim();
        if (!s || s.startsWith('#')) continue;
        const i = s.indexOf('=');
        if (i <= 0) continue;
        const k = s.slice(0, i).trim();
        const v = s.slice(i + 1).trim().replace(/^["']|["']$/g, '');
        if (!(k in process.env)) process.env[k] = v;
      }
    } catch {}
  }
}

// ─── 配置 ──────────────────────────────────────────────────────────────
const APP_ID = process.env.FEISHU_APP_ID || '';
const APP_SECRET = process.env.FEISHU_APP_SECRET || '';
const DOMAIN = (process.env.FEISHU_DOMAIN || 'feishu').toLowerCase(); // feishu | lark
const PROJECT_DIR = path.resolve(process.env.CLAUDE_PROJECT_DIR || process.cwd());
const ACP_BIN = process.env.ACP_BIN || path.join(__dirname, 'node_modules', '.bin', 'claude-code-acp');
const ALLOWED_CHAT_IDS = toSet(process.env.ALLOWED_CHAT_IDS);
const ALLOWED_USERS = toSet(process.env.ALLOWED_USERS);
// 机主（可执行 /attach /reset 等斜杠命令）。留空 = 所有白名单用户都可执行
const OWNER_USERS = toSet(process.env.OWNER_USERS);
const GROUP_REQUIRE_MENTION = (process.env.GROUP_REQUIRE_MENTION ?? 'true') !== 'false';
const CHUNK_LIMIT = parseInt(process.env.TEXT_CHUNK_LIMIT || '4000', 10);
const IDLE_MS = parseInt(process.env.IDLE_TIMEOUT_MIN || '30', 10) * 60_000;
const PERMISSION_TIMEOUT_MS = parseInt(process.env.PERMISSION_TIMEOUT_SEC || '300', 10) * 1000;
// 回合级超时：Claude Code 连不上 API（缺代理）等场景下防止永久 thinking
const TURN_TIMEOUT_MIN = parseInt(process.env.TURN_TIMEOUT_MIN || '10', 10);   // 空闲超时（分钟）：连续 N 分钟无任何 session/update 才中断，长任务持续有输出不误杀
// 卡片心跳：超过该间隔没有新回填（如长时间跑工具）就重刷一次内容，防卡片实体过期
const CARD_HEARTBEAT_MS = parseInt(process.env.CARD_HEARTBEAT_MS || '60000', 10);
const THINKING_MS = parseInt(process.env.THINKING_PLACEHOLDER_MS || '3000', 10);
const MAX_TOOL_EVENTS_PER_TURN = 15;
const PLAN_THROTTLE_MS = 10_000;
// 允许机器人把哪些本地目录的文件发回飞书（防外泄），逗号分隔；空 = 禁止
const ALLOWED_OUTBOUND_DIRS = (process.env.ALLOWED_OUTBOUND_DIRS || '')
  .split(',').map(s => s.trim()).filter(Boolean).map(p => path.resolve(p));
// 出站图片：agent 在正文里写 ![](/abs/path.png) → 桥接剥离该行并在卡片后单独发图片消息
const MAX_OUTBOUND_IMAGES = Math.max(1, parseInt(process.env.MAX_OUTBOUND_IMAGES || '4', 10));
const OUTBOUND_IMAGE_MAX_BYTES = 10 * 1024 * 1024;   // 飞书图片上传上限 10MB
const OUTBOUND_IMAGE_EXTS = new Set(['.png', '.jpg', '.jpeg', '.webp', '.gif', '.bmp']);

// 表情回应：收到 GLANCE（👀类），完成换 DONE（✅）。合法 key 见开放平台"表情文案说明"
const REACTIONS_ENABLED = (process.env.REACTIONS_ENABLED ?? 'true') !== 'false';
const REACTION_RECEIVED = process.env.REACTION_RECEIVED || 'GLANCE';
const REACTION_DONE = process.env.REACTION_DONE || 'DONE';

// 群聊上下文：@机器人时自动拉取最近群消息作为背景（需 im:message.group_msg 权限，缺失时自动降级）
const GROUP_CONTEXT_ENABLED = (process.env.GROUP_CONTEXT_ENABLED ?? 'true') !== 'false';
const GROUP_CONTEXT_LIMIT = Math.min(parseInt(process.env.GROUP_CONTEXT_LIMIT || '20', 10), 50);

// 群聊回复/审批请求自动 @ 提问人（DM 不加）
const AT_ASKER = (process.env.AT_ASKER ?? 'true') !== 'false';

// 审批用交互卡片按钮（发送失败自动降级为编号文本）
const CARD_PERMISSIONS = (process.env.CARD_PERMISSIONS ?? 'true') !== 'false';

// bridge 不新建会话，只连接本机已有会话。默认必须 /attach 手动绑定；
// 设为 true 才允许未绑定时自动接入项目最近的已有会话
const AUTO_ATTACH_LATEST = (process.env.AUTO_ATTACH_LATEST ?? 'false') !== 'false';

// 流式输出：生成中用交互卡片承载，按节流 patch 全文（飞书仅支持更新卡片消息；
// 单条消息更新有频控 code=230020，节流需 ≥2s）
const STREAM_THROTTLE_MS = parseInt(process.env.STREAM_THROTTLE_MS || '2000', 10);

// 默认 bypass：会话建立后切到 bypassPermissions，不再弹审批（root 运行需 IS_SANDBOX=1）
const BYPASS_PERMISSIONS = (process.env.BYPASS_PERMISSIONS ?? 'true') !== 'false';
// 中间过程（🔧 工具调用 / 📋 计划）默认不展示，只流式最终消息
const SHOW_TOOL_PROGRESS = (process.env.SHOW_TOOL_PROGRESS ?? 'false') !== 'false';
// 群聊精简卡片：工作态只显示一行进度（不流式叙述、不列工具行），定稿只留答复 + 一行页脚统计，
// 避免群聊里卡片过高把人与人的对话刷出屏幕。设 false 恢复与私聊一致的完整卡片
const GROUP_COMPACT_CARD = (process.env.GROUP_COMPACT_CARD ?? 'true') !== 'false';
// 群聊精简卡片时附带"回答要精简"的 prompt 约束（默认开）
const GROUP_CONCISE_ANSWER = (process.env.GROUP_CONCISE_ANSWER ?? 'true') !== 'false';

function toSet(s) {
  return new Set((s || '').split(',').map(x => x.trim()).filter(Boolean));
}

// 实例名：multi.js 为每个项目注入 INSTANCE_NAME，隔离 state/pid，支持一机多桥
const INSTANCE_NAME = (process.env.INSTANCE_NAME || 'default').trim().replace(/[^\w.-]/g, '_') || 'default';

const STATE_FILE = INSTANCE_NAME === 'default'
  ? path.join(__dirname, 'state', 'sessions.json')
  : path.join(__dirname, 'state', INSTANCE_NAME, 'sessions.json');
function normalizeState(s) {
  if (!s || typeof s !== 'object') return { sessions: {} };
  if (!s.sessions || typeof s.sessions !== 'object') s.sessions = {};
  return s;
}
let state = { sessions: {} };
try {
  if (fs.existsSync(STATE_FILE)) state = normalizeState(JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')));
} catch (e) {
  console.error('[WARN] state file unreadable, starting fresh:', e.message);
}
/** worker 读绑定前重读磁盘：/attach 可能由外部/重启后的写入，避免用启动时的旧快照 */
function reloadState() {
  try {
    if (fs.existsSync(STATE_FILE)) state = normalizeState(JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')));
  } catch { /* 保留内存态 */ }
}
function saveState() {
  fs.mkdirSync(path.dirname(STATE_FILE), { recursive: true });
  fs.writeFileSync(STATE_FILE, JSON.stringify(state, null, 2));
}

// ─── 纯函数（可自测） ──────────────────────────────────────────────────

/** 按行分块，单行超长硬切 */
export function chunkText(text, limit) {
  if (!text) return [];
  if (text.length <= limit) return [text];
  const out = [];
  let cur = '';
  for (let line of text.split('\n')) {
    while (line.length > limit) {
      if (cur) { out.push(cur); cur = ''; }
      out.push(line.slice(0, limit));
      line = line.slice(limit);
    }
    if (cur && (cur + '\n' + line).length > limit) { out.push(cur); cur = line; }
    else cur = cur ? cur + '\n' + line : line;
  }
  if (cur) out.push(cur);
  return out;
}

/** 从飞书 text/post 消息提取纯文本 */
export function extractInboundText(message) {
  let c;
  try { c = JSON.parse(message.content || 'null'); } catch { return ''; }
  if (message.message_type === 'text') return String(c?.text ?? '');
  if (message.message_type === 'post' && Array.isArray(c?.content)) {
    const lines = c.content.map(line =>
      (line || []).map(seg => (seg.tag === 'a' ? (seg.text || seg.href || '') : (seg.text ?? ''))).join('')
    );
    return (c.title ? c.title + '\n' : '') + lines.join('\n');
  }
  return '';
}

/** 群聊文本清理：去掉 @ 占位符 */
export function stripMentions(text) {
  return (text || '').replace(/@_user_\d+\s*/g, '').trim();
}

/** 从 image/post 消息的原始 content(JSON 字符串) 提取图片 key 列表 */
export function extractImages(msgType, contentJson) {
  try {
    const c = JSON.parse(contentJson || '');
    if (msgType === 'image') return c.image_key ? [c.image_key] : [];
    if (msgType === 'post') {
      const keys = [];
      for (const line of (Array.isArray(c.content) ? c.content : [])) {
        for (const el of (Array.isArray(line) ? line : [])) {
          if (el?.tag === 'img' && el.image_key) keys.push(el.image_key);
        }
      }
      return keys;
    }
  } catch { /* 解析失败当无图 */ }
  return [];
}

/** 审批答复解析：数字选项 / y-n；其他返回 null（当普通消息处理） */export function parsePermissionReply(text, options) {
  const t = (text || '').trim().toLowerCase();
  if (['n', 'no', '拒绝', '取消'].includes(t)) return { outcome: { outcome: 'cancelled' } };
  if (/^\d+$/.test(t)) {
    const i = parseInt(t, 10) - 1;
    if (i === -1 || t === '0') return { outcome: { outcome: 'cancelled' } };
    if (i < options.length) return { outcome: { outcome: 'selected', optionId: options[i].optionId } };
  }
  return null;
}

/** 出站本地文件白名单检查（借鉴参考实现的防外泄逻辑） */
export function isAllowedOutboundPath(p, allowedDirs) {
  if (!allowedDirs.length) return false;
  const abs = path.resolve(p);
  return allowedDirs.some(d => abs.startsWith(d + path.sep) || abs === d);
}

/** 从 agent 正文提取 markdown 图片引用 ![说明](路径)，返回剥离后的正文与图片列表（相对路径按项目根解析） */
export function extractOutboundImages(text, { projectDir = '' } = {}) {
  const images = [];
  const body = String(text || '').replace(/!\[([^\]]*)\]\(([^)\n]+)\)/g, (_m, alt, raw) => {
    const p = raw.trim().replace(/^<|>$/g, '');
    if (p) images.push({ alt: alt.trim(), path: path.isAbsolute(p) ? p : path.resolve(projectDir, p) });
    return '';
  }).replace(/[ \t]+$/gm, '').replace(/\n{3,}/g, '\n\n').trim();
  return { body, images };
}

/** 卡片展示用：剥离 markdown 图片引用（图片由桥接单独发送，不在正文露出本地路径） */
export function stripImageRefs(text) {
  return String(text || '').replace(/!\[[^\]]*\]\([^)\n]+\)/g, '');
}

/** 出站图片校验：白名单目录内 + 支持的格式 + 非空 + 不超 10MB */
export function validateOutboundImage(p, allowedDirs, { maxBytes = OUTBOUND_IMAGE_MAX_BYTES } = {}) {
  if (!isAllowedOutboundPath(p, allowedDirs)) return { ok: false, reason: '路径不在 ALLOWED_OUTBOUND_DIRS 白名单内' };
  if (!OUTBOUND_IMAGE_EXTS.has(path.extname(p).toLowerCase())) return { ok: false, reason: '不是支持的图片格式（png/jpg/jpeg/webp/gif/bmp）' };
  try {
    const st = fs.statSync(p);
    if (!st.isFile()) return { ok: false, reason: '不是文件' };
    if (!st.size) return { ok: false, reason: '空文件' };
    if (st.size > maxBytes) return { ok: false, reason: `超过 ${Math.round(maxBytes / 1024 / 1024)}MB` };
  } catch {
    return { ok: false, reason: '文件不存在或不可读' };
  }
  return { ok: true };
}

/** 把 message.list 返回的 items（时间倒序）格式化为时间正序的背景上下文；无内容返回 '' */
export function formatGroupContext(items, excludeMessageId) {
  const chronological = [...(items ?? [])].reverse();
  const lines = [];
  for (const m of chronological) {
    if (!m || m.deleted || m.message_id === excludeMessageId) continue;
    const senderType = m.sender?.sender_type;
    if (senderType === 'app') continue;                       // 跳过机器人自己的消息
    const name = m.sender?.sender_name
      || m.sender?.id?.slice(-6)
      || '未知';
    const text = extractInboundText({ message_type: m.msg_type, content: m.body?.content });
    const clean = stripMentions(text);
    const imgs = extractImages(m.msg_type, m.body?.content).length;
    const fallback = m.msg_type === 'image' ? '[image]' : (imgs ? `[图片×${imgs}]` : `[${m.msg_type || '消息'}]`);
    lines.push(`[${name}] ${clean ? (imgs ? `${clean} [图片×${imgs}]` : clean) : fallback}`);
  }
  if (!lines.length) return '';
  return `【群聊最近 ${lines.length} 条消息 —— 背景上下文，不是对你说的话】\n${lines.join('\n')}\n\n`;
}

/** 从群聊历史消息里收集图片（时间正序；跳过当前消息/机器人/已删除），供随当前回合一起送给模型 */
export function collectContextImages(items, excludeMessageId) {
  const chronological = [...(items ?? [])].reverse();
  const out = [];
  for (const m of chronological) {
    if (!m || m.deleted || m.message_id === excludeMessageId) continue;
    if (m.sender?.sender_type === 'app') continue;
    for (const key of extractImages(m.msg_type, m.body?.content)) {
      out.push({ messageId: m.message_id, imageKey: key });
    }
  }
  return out;
}

/** 群聊回复/审批请求自动 @ 提问人用的 <at> 前缀（openId 空则返回 ''） */
export function atPrefix(openId) {
  return openId ? `<at user_id="${openId}"></at>\n` : '';
}

/** 提取正文首行的「#T 标题」约定（agent 按桥接规则生成），返回干净标题与剥离后的正文 */
export function extractTitle(text) {
  const m = String(text || '').match(/^\s*#T\s*(.+?)\s*\n/);
  if (!m) return { title: '', body: String(text || '') };
  return { title: m[1].trim().slice(0, 30), body: String(text).replace(/^\s*#T.*\n+/, '') };
}

/** 流式展示层：空缓冲显示思考中（#T 行已在入缓冲前过滤，这里只做兜底） */
export function liveDisplay(s) {
  const t = String(s || '');
  return t.trim() ? t : '💭 思考中…';
}

/** 剥离正文里所有「#T 标题」行（约定行可能出现在段中间：工具间叙述后紧跟最终答复） */
export function stripTLines(text) {
  return String(text || '').replace(/^[ \t]*#T[^\n]*\n+/gm, '');
}

/** 提取正文末尾的「#A 话题回复」约定行（#A [@姓名] 提示语），返回剥离后的正文与行动文案 */
export function extractActionLine(text) {
  const s = String(text || '');
  const m = s.match(/^[ \t]*#A[:：\s]+([^\n]+)$/m);
  if (!m) return { body: s, action: '' };
  const action = m[1].trim();
  const body = s.replace(m[0], '').replace(/[ \t]+$/gm, '').replace(/\n{3,}/g, '\n\n').trim();
  return { body, action };
}

/** 卡片展示用：剥离 #A 行（话题回复内容不上卡） */
export function stripActionLines(text) {
  return String(text || '').replace(/^[ \t]*#A[:：\s]+[^\n]*\n?/gm, '');
}

/**
 * 回合展示段 → 卡片正文 markdown：文字段剥 #T 行，工具段引用行带 ⏳/✅/❌ 状态。
 * 长任务防护：只保留最近 maxTools 条工具行，更早的折叠为一行计数
 * （页脚"已调用 N 次工具"始终显示全量；定稿卡不含工具行，不受此限）。
 */
export function renderSegments(segs, { maxTools = 12 } = {}) {
  const list = segs ?? [];
  const toolTotal = list.reduce((n, s) => n + (s.type === 'tool' ? 1 : 0), 0);
  const hidden = Math.max(0, toolTotal - maxTools);
  const parts = [];
  if (hidden > 0) parts.push(`> ⋯ 前 ${hidden} 次工具调用已折叠`);
  let seen = 0;
  for (const s of list) {
    if (s.type === 'tool') {
      if (++seen <= hidden) continue;
      const mark = s.status === 'failed' ? '❌' : s.status === 'completed' ? '✅' : '⏳';
      parts.push(`> ${mark} 🔧 #${s.n} ${s.title}`);
    } else {
      const t = stripAtNames(stripImageRefs(stripActionLines(stripTLines(s.text))));
      if (t.trim()) parts.push(t);
    }
  }
  return parts.join('\n\n');
}

/** 工具标题分类 → 统计桶 */
export function classifyTool(title) {
  const t = String(title).toLowerCase().trim();
  if (/(delete|remove|rm\s)/.test(t)) return 'del';
  if (t.startsWith('`')) return 'cmd';   // 适配器把 shell 命令原文用反引号包成标题
  if (/(command|shell|bash|exec|run\s|terminal|git |npm |npx |cd |node |python|sleep |jcli |curl |docker |kubectl |pnpm |yarn |make |cargo )/.test(t)) return 'cmd';
  if (/(write|create)/.test(t)) return 'write';
  if (/(edit|update|replace|patch)/.test(t)) return 'edit';
  if (/(read|list|cat |ls |glob|search|fetch|view|grep)/.test(t)) return 'read';
  return 'other';
}

/** 定稿首行：活动统计摘要（无工具则空串；"其他"直接点名是什么工具） */
export function statsLine(s) {
  if (!s.tools) return '';
  const bits = [`${s.tools} 次工具调用`];
  if (s.cmd) bits.push(`${s.cmd} 命令`);
  if (s.read) bits.push(`${s.read} 读取`);
  if (s.write) bits.push(`${s.write} 写文件`);
  if (s.edit) bits.push(`${s.edit} 改文件`);
  if (s.del) bits.push(`${s.del} 删文件`);
  if (s.other) {
    const names = (s.otherNames ?? []).slice(0, 3).join('、');
    bits.push(`${s.other} 其他${names ? `（${names}${s.other > 3 ? ' 等' : ''}）` : ''}`);
  }
  return `🔨 本次 ${bits.join(' · ')}`;
}

/** 群聊精简模式：工作态一行进度（不流式叙述、不列工具行） */
export function compactProgressLine(s) {
  const n = s?.tools ?? 0;
  return n ? `⏳ 正在处理…（已调用 ${n} 次工具）` : '⏳ 正在处理…';
}

/** 群聊精简模式：定稿页脚 = 统计 + 耗时（无工具则只留耗时） */
export function compactFooter(s, dur) {
  const st = statsLine(s);
  return st ? `${st} · ⏱ ${dur}s` : `⏱ 本次回复耗时 ${dur}s`;
}

/** 桥接规则前缀：群聊精简卡片时附加"回答要精简"的 prompt 约束（避免长文刷屏） */
export function buildBridgeRule({ concise = false, allowedImageDirs = [] } = {}) {
  let r = '【桥接规则】禁止自行用 Bash/curl 调用飞书 API 发消息或 @ 人——会把回复发到错误的会话。\n'
    + '最终回复的第一行必须是「#T <不超过15字的本次任务概括>」（单独一行，桥接会剥离并作为卡片标题），然后空一行再写正文。\n'
    + '卡片下方会有一条话题回复用来 @ 人并提醒：在最终回复最后单独一行写「#A [@姓名] <提示语>」即可自定义文案与 @ 对象'
    + '（例如「#A @张三 代码已改完，请 review」「#A @李四 探查完成，请指示下一步」「#A 报告已出，请给方向」）。'
    + '不写 @姓名 时默认 @ 提问者；若提问者让你产出后通知/交给别人，或语义上下一步该由别人处理，就 @ 对应的人（姓名须来自群聊上下文中的成员）。'
    + '不写 #A 行时桥接默认 @ 提问者并说「回复已完成，见上方卡片」。正文里的 @姓名 会被剥离，仅作为话题回复的 @ 对象。\n';
  if (allowedImageDirs?.length) {
    r += '【发图片】需要在回复里附带图片时，在正文中写 markdown 图片语法「![说明](/图片绝对路径.png)」，'
      + `图片必须在这些目录内：${allowedImageDirs.join('、')}；桥接会剥离该行，并在文字卡片后单独发送图片消息。\n`;
  }
  if (concise) {
    r += '【回复要精简】本回复会以卡片展示在群聊里，请先给结论/结果，再只列必要细节；'
      + '不要复述排查过程，不要重复贴大段代码/日志/命令输出（需要时只贴关键几行）；'
      + '总长尽量控制在 300 字以内，一两句话能讲清就不要展开。\n';
  }
  return r;
}

/** 飞书 SDK 报错提取 code/msg，日志用 */
export function errInfo(e) {
  const d = e?.response?.data;
  return d ? `code=${d.code} msg=${d.msg}` : String(e?.message || e).slice(0, 500);
}

/** 正文里的 @人名 候选（排除 email/版本号等前面粘连单词的情况） */
export function findMentionNames(text) {
  const out = [];
  for (const m of String(text || '').matchAll(/(?<![\w.@])@([\p{Script=Han}A-Za-z][\p{Script=Han}A-Za-z0-9_·]{1,23})/gu)) {
    out.push(m[1]);
  }
  return [...new Set(out)];
}

/** 卡片正文剥离 @人名：卡片渲染不了 at（只是灰字），真 @ 由卡片话题回复统一送达，避免双份 */
export function stripAtNames(text) {
  return String(text || '')
    .replace(/(?<![\w.@])@[\p{Script=Han}A-Za-z][\p{Script=Han}A-Za-z0-9_·]{1,23}[ \t]*/gu, '')
    .replace(/[ \t]+$/gm, '');
}

/** 把正文中能在花名册里匹配到的 @人名 替换成真实 <at> 标签（仅文本消息可用；卡片渲染不了） */
export function inlineMentions(text, roster) {
  return String(text || '').replace(
    /(?<![\w.@])@([\p{Script=Han}A-Za-z][\p{Script=Han}A-Za-z0-9_·]{1,23})/gu,
    (all, name) => roster[name] ? `<at user_id="${roster[name]}">${name}</at>` : all);
}

/**
 * 构造卡片话题回复：
 * - 有 agent 的 #A 行动行：用它生成的文案，@ 它点名的人（花名册解析）；没点名默认 @ 提问者；
 * - 没有 #A 行：回退旧文案「回复已完成，见上方卡片」，@ 提问者（群聊还带上正文 @ 到的人）。
 * 返回 { text, targets, unresolved }；text 为空表示不发。
 */
export function buildThreadReply({ action = '', askerAt = '', askerName = '', roster = {}, bodyText = '' } = {}) {
  const fallback = '回复已完成，见上方卡片';
  if (action) {
    const names = findMentionNames(action);
    const plain = stripAtNames(action).replace(/\s+/g, ' ').trim() || fallback;
    const targets = [];
    const unresolved = [];
    for (const n of names) {
      const id = roster[n];
      if (id) {
        if (!targets.some(t => t.id === id)) targets.push({ name: n, id });
      } else unresolved.push(n);
    }
    const parts = targets.map(t => `<at user_id="${t.id}">${t.name}</at>`);
    if (!parts.length && askerAt) parts.push(askerAt.trim());
    return { text: `${parts.join(' ')}${parts.length ? ' ' : ''}${plain}`.trim(), targets, unresolved };
  }
  const parts = [];
  if (askerAt) parts.push(askerAt.trim());
  for (const n of findMentionNames(bodyText)) {
    if (roster[n] && n !== askerName) parts.push(`<at user_id="${roster[n]}">${n}</at>`);
  }
  if (!parts.length) return { text: '', targets: [], unresolved: [] };
  return { text: `${parts.join(' ')} ${fallback}`, targets: [], unresolved: [] };
}

/** 从入站事件积累"群成员花名册"：name → open_id（无需通讯录权限） */
function noteRoster(chatId, openId, name) {
  if (!openId || !name) return;
  const r = state.roster ??= {};
  const chat = r[chatId] ??= {};
  if (chat[name] !== openId) { chat[name] = openId; saveState(); }
}

/** 可外部 resolve 的 promise（挂起 channel.stream 的 producer 直到回合结束） */
function deferred() {
  let resolve;
  const promise = new Promise((r) => { resolve = r; });
  return { promise, resolve };
}

/** action_value 可能是对象或 JSON 字符串 */
export function parseActionValue(raw) {
  if (!raw) return null;
  if (typeof raw === 'object') return raw;
  try { return JSON.parse(raw); } catch { return null; }
}

/** 归一化 card.action.trigger 载荷（兼容 SDK 扁平字段与 v2 回调嵌套结构） */
export function normalizeCardEvent(raw) {
  const r = raw ?? {};
  const e = r.event ?? r;
  const action = e.action ?? {};
  const ctx = e.context ?? {};
  const operator = e.operator ?? {};
  return {
    eventId: r.event_id ?? e.event_id ?? '',
    token: e.token ?? r.token ?? '',
    messageId: ctx.open_message_id ?? e.open_message_id ?? e.message_id ?? r.message_id ?? '',
    chatId: ctx.open_chat_id ?? e.chat_id ?? r.chat_id ?? '',
    operatorOpenId: operator.open_id ?? e.operator_id ?? r.operator_id ?? '',
    actionTag: action.tag ?? e.action_tag ?? r.action_tag ?? '',
    value: parseActionValue(action.value ?? e.action_value ?? r.action_value),
  };
}

/** 审批卡片（Card 2.0）：每个 ACP option 一个回调按钮 */
export function buildPermissionCard(permId, title, options) {
  const styleFor = (o) => {
    if (o.kind?.startsWith('reject')) return 'danger';
    if (o.kind === 'allow_once') return 'primary_filled';
    return 'default';
  };
  return {
    schema: '2.0',
    header: {
      title: { tag: 'plain_text', content: '🔐 Claude Code 审批请求' },
      template: 'orange',
    },
    body: {
      elements: [
        { tag: 'markdown', content: `**操作**：${title}` },
        ...options.map((o, i) => ({
          tag: 'button',
          text: { tag: 'plain_text', content: `${i + 1}. ${o.name}` },
          type: styleFor(o),
          width: 'fill',
          behaviors: [{ type: 'callback', value: { a: 'perm', p: permId, o: o.optionId } }],
        })),
      ],
    },
  };
}

/** 已处理的卡片（按钮禁用，显示结果） */
export function buildSettledCard(title, options, chosen, label) {
  return {
    schema: '2.0',
    header: {
      title: { tag: 'plain_text', content: chosen?.kind?.startsWith('reject') || !chosen ? '🚫 审批已结束' : '✅ 审批已通过' },
      template: chosen && !chosen.kind?.startsWith('reject') ? 'green' : 'neutral',
    },
    body: {
      elements: [
        { tag: 'markdown', content: `**操作**：${title}\n\n${label}` },
        ...options.map((o, i) => ({
          tag: 'button',
          text: { tag: 'plain_text', content: `${i + 1}. ${o.name}${o.optionId === chosen?.optionId ? ' ←' : ''}` },
          type: 'default',
          width: 'fill',
          disabled: true,
          behaviors: [{ type: 'callback', value: { a: 'noop' } }],
        })),
      ],
    },
  };
}

/** 斜杠命令权限：未配置机主则不限制 */
export function canRunCommand(openId, ownerSet) {
  return ownerSet.size === 0 || ownerSet.has(openId);
}

/** Claude Code 项目目录 → ~/.claude/projects 下的 slug 目录名 */
export function slugify(p) {
  return p.replace(/[^a-zA-Z0-9]/g, '-');
}

/** 从 JSONL 行里提取首条用户消息摘要（跳过工具结果/命令回显） */
export function parseSessionPreview(lineText, maxLen = 60) {
  try {
    const j = JSON.parse(lineText);
    if (j.type !== 'user' || !j.message) return '';
    const c = j.message.content;
    let text = '';
    if (typeof c === 'string') text = c;
    else if (Array.isArray(c)) text = c.filter(b => b?.type === 'text').map(b => b.text).join(' ');
    text = text.trim();
    if (!text || text.startsWith('<') || text.startsWith('Caveat:')) return '';
    return text.length > maxLen ? text.slice(0, maxLen) + '…' : text;
  } catch { return ''; }
}

/** 列出项目最近的 Claude Code 会话（按 mtime 倒序） */
export function listRecentSessions(projectDir, limit = 5) {
  const root = path.join(os.homedir(), '.claude', 'projects');
  const slug = slugify(projectDir);
  let dir = path.join(root, slug);
  if (!fs.existsSync(dir)) {
    // 兜底：前缀匹配（不同 Claude Code 版本对 . _ 的处理略有差异）
    try {
      const hit = fs.readdirSync(root).find(d => d.startsWith(slug) || slug.startsWith(d));
      if (!hit) return [];
      dir = path.join(root, hit);
    } catch { return []; }
  }
  const out = [];
  for (const f of fs.readdirSync(dir).filter(f => f.endsWith('.jsonl'))) {
    const full = path.join(dir, f);
    try {
      const st = fs.statSync(full);
      let preview = '';
      const fd = fs.openSync(full, 'r');
      const buf = Buffer.alloc(128 * 1024);
      const n = fs.readSync(fd, buf, 0, buf.length, 0);
      fs.closeSync(fd);
      for (const line of buf.slice(0, n).toString('utf8').split('\n')) {
        preview = parseSessionPreview(line);
        if (preview) break;
      }
      out.push({ id: f.replace(/\.jsonl$/, ''), mtime: st.mtimeMs, preview });
    } catch {}
  }
  out.sort((a, b) => b.mtime - a.mtime);
  return out.slice(0, limit);
}

// ─── 飞书客户端 ────────────────────────────────────────────────────────
const isSelftest = process.argv.includes('--selftest');

let client = null;   // = channel.rawClient，boot() 时创建，自测模式不实例化
let channel = null;  // LarkChannel（官方高层通道），boot() 时创建

async function sendText(chatId, text) {
  return channel.send(chatId, { text });
}
async function deleteMessage(messageId) {
  return client.im.v1.message.delete({ path: { message_id: messageId } });
}
async function sendChunks(chatId, text) {
  try { await channel.send(chatId, { text }); } catch (e) { console.error('[send fail]', e?.message || e); }
}
async function sendCard(chatId, card) {
  return channel.send(chatId, { card });
}
async function patchCard(messageId, card) {
  // CardKit 卡片实体更新（channel 内部处理实体 ID 映射，无 inline 卡片限制）
  return channel.updateCard(messageId, card);
}

/** 发送 agent 正文里引用的本地图片（独立图片消息，best-effort；白名单/格式/大小校验不过就跳过并记日志） */
async function sendOutboundImages(chatId, images) {
  let sent = 0;
  for (const img of (images || []).slice(0, MAX_OUTBOUND_IMAGES)) {
    const v = validateOutboundImage(img.path, ALLOWED_OUTBOUND_DIRS);
    if (!v.ok) {
      console.error(`[img] 跳过外发图片 ${img.path}: ${v.reason}`);
      continue;
    }
    try {
      const r = await channel.send(chatId, { image: { source: img.path } });
      sent++;
      console.log(`[img] 已发送图片 ${img.path} → msg=${r?.messageId || '-'}`);
    } catch (e) {
      console.error(`[img] 发送图片失败 ${img.path}:`, errInfo(e));
    }
  }
  if (images?.length > MAX_OUTBOUND_IMAGES) {
    console.log(`[img] 本回合图片 ${images.length} 张，仅发送前 ${MAX_OUTBOUND_IMAGES} 张`);
  }
  return sent;
}

// ─── 表情回应（best-effort，失败不影响主流程） ─────────────────────────
const badEmoji = new Set();   // 配错 emoji_type 时只报一次，不刷屏
async function addReaction(messageId, emojiType) {
  if (!REACTIONS_ENABLED || !messageId || !emojiType || badEmoji.has(emojiType)) return '';
  try {
    return await channel.addReaction(messageId, emojiType);
  } catch (e) {
    badEmoji.add(emojiType);
    console.error(`[reaction] emoji_type "${emojiType}" 无效或无权限，已停用该表情（检查 .env 的 REACTION_* 与 im:message.reaction 权限）`);
    return '';
  }
}
async function removeReaction(messageId, reactionId) {
  if (!REACTIONS_ENABLED || !messageId || !reactionId) return;
  try { await channel.removeReaction(messageId, reactionId); }
  catch (e) { console.error('[reaction del fail]', e?.message || e); }
}

// ─── 群聊上下文拉取（增量：只拉水位线之后的新消息，避免跨回合重复投喂） ───
export function maxCreateTime(items) {
  let max = 0;
  for (const m of items ?? []) {
    const t = Number(m?.create_time ?? 0);
    if (Number.isFinite(t) && t > max) max = t;
  }
  return max;
}

/** 水位线（毫秒）→ start_time 参数（秒）。未来值/0 → 返回 '' 走全量窗口 */
export function toStartParam(sinceTs, nowSec = Math.floor(Date.now() / 1000)) {
  if (!sinceTs) return '';
  const sec = sinceTs > 1e12 ? Math.floor(sinceTs / 1000) : sinceTs;   // 毫秒/秒都兼容
  return sec >= nowSec ? '' : String(sec + 1);
}

async function fetchGroupContext(chatId, excludeMessageId, sinceTs) {
  if (!GROUP_CONTEXT_ENABLED) return { text: '', watermark: 0, images: [] };
  try {
    const st = toStartParam(sinceTs);
    const res = await client.im.v1.message.list({
      params: {
        container_id_type: 'chat',
        container_id: chatId,
        ...(st ? { start_time: st } : {}),
        sort_type: 'ByCreateTimeDesc',
        page_size: GROUP_CONTEXT_LIMIT,
        with_sender_name: true,
      },
    });
    const items = res?.data?.items ?? [];
    // 顺手把历史消息里的发言人补进花名册（agent 用 #A @姓名 时才能解析出 open_id）
    let rosterChanged = false;
    const chatRoster = (state.roster ??= {})[chatId] ??= {};
    for (const m of items) {
      const s = m?.sender;
      if (s?.sender_type === 'user' && s.id && s.sender_name && chatRoster[s.sender_name] !== s.id) {
        chatRoster[s.sender_name] = s.id;
        rosterChanged = true;
      }
    }
    if (rosterChanged) saveState();
    return {
      text: formatGroupContext(items, excludeMessageId),
      watermark: maxCreateTime(items),   // 含被排除的当前消息 → 下轮不再重复
      images: collectContextImages(items, excludeMessageId),   // 上下文里新带的图片也随本回合送给模型
    };
  } catch (e) {
    // 打印飞书返回体里的真实错误码（HTTP 400 的笼统消息没有诊断价值）
    const d = e?.response?.data;
    console.error(`[group context fail] code=${d?.code ?? '-'} msg=${d?.msg ?? (e?.message || e)}` +
      '（多为缺 im:message.group_msg 权限或未发布版本；234006=机器人不在群里）');
    return { text: '', watermark: 0, images: [] };
  }
}

function bumpCtxWatermark(chatId, ts) {
  if (!ts) return;
  const st = state.sessions[chatId] ??= {};
  if (ts > (st.lastCtxTs ?? 0)) { st.lastCtxTs = ts; saveState(); }
}

// ─── 入站图片：下载消息资源 → ACP image 块 ─────────────────────────────
const IMAGE_MAX_BYTES = 4 * 1024 * 1024;   // base64 后约 5.3MB，贴近 Anthropic 单图上限
const IMAGE_MIME_OK = new Set(['image/png', 'image/jpeg', 'image/jpg', 'image/gif', 'image/webp']);
const MAX_INBOUND_IMAGES = 4;              // 单回合最多送 4 张图（当前消息 + 群聊上下文里的图片）
function streamToBuffer(stream) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    stream.on('data', (c) => chunks.push(c));
    stream.on('end', () => resolve(Buffer.concat(chunks)));
    stream.on('error', reject);
  });
}
/** 下载用户发的图片（messageResource，需 im:resource 权限）；失败/超限/不支持格式返回 null */
async function downloadImage(messageId, imageKey) {
  try {
    const res = await client.im.v1.messageResource.get({
      path: { message_id: messageId, file_key: imageKey },
      params: { type: 'image' },
    });
    const mime = String(res.headers?.['content-type'] || 'image/png').split(';')[0].toLowerCase();
    if (!IMAGE_MIME_OK.has(mime)) {
      console.error(`[img] 不支持的图片格式 ${mime} key=${imageKey}`);
      return null;
    }
    const buf = await streamToBuffer(res.getReadableStream());
    if (!buf.length || buf.length > IMAGE_MAX_BYTES) {
      console.error(`[img] 大小不合适用（${buf.length}B）key=${imageKey}`);
      return null;
    }
    return { type: 'image', data: buf.toString('base64'), mimeType: mime };
  } catch (e) {
    const d = e?.response?.data;
    // 常见原因：缺 im:resource（获取消息中的资源文件）权限
    console.error(`[img] 下载失败 code=${d?.code ?? '-'} msg=${d?.msg ?? (e?.message || e)}`);
    return null;
  }
}

// ─── 去重（借鉴参考实现的 TTL Map） ────────────────────────────────────
const seen = new Map();
const SEEN_TTL_MS = 10 * 60 * 1000;
function isDuplicate(messageId) {
  const now = Date.now();
  for (const [k, ts] of seen) if (now - ts > SEEN_TTL_MS) seen.delete(k);
  if (!messageId) return false;
  if (seen.has(messageId)) return true;
  seen.set(messageId, now);
  return false;
}

// ─── ACP worker：每个飞书会话一个 claude-code-acp 子进程 ──────────────
const workers = new Map(); // chatId -> ChatWorker

// ─── 回合卡片（channel.send 发内联卡 + im.message.patch 节流整卡刷新）──
// 为什么不用 cardkit 实体：实测 cardkit.v1.card.update 实体 PUT 静默无效
// （定稿返回成功但卡片冻在建卡态），streaming_mode:true 实体 header 还被永久锁死。
// 改走审批卡同款路径：channel.send({card}) 发卡 + channel.updateCard
// （im.v1.message.patch 内联卡片 JSON）——该路径在生产环境实测可反复更新，
// header/正文/页脚都能改，内容按 STREAM_THROTTLE_MS 节流刷新，观感仍是流式卡片。
const STREAM_ELEMENT_ID = 'stream_md';

export function buildTurnCard({ body = '', footer = '', streaming = false, done = false, title = '' }) {
  const elements = [{ tag: 'markdown', element_id: STREAM_ELEMENT_ID, content: body || '💭 思考中…' }];
  // 页脚用 markdown 元素：schema V2 已移除 note 标签（带 note 的卡直接 400，code=230099）
  if (footer) elements.push({ tag: 'hr' }, { tag: 'markdown', content: `<font color='grey'>${footer}</font>` });
  const head = title ? `${done ? '✅' : '💭'} ${title}` : (done ? '✅ 回复完成' : '💭 工作中...');
  return {
    schema: '2.0',
    config: {
      streaming_mode: streaming,
      update_multi: true,
      summary: { content: (title || body || '思考中').replace(/\s+/g, ' ').trim().slice(0, 40) },
    },
    header: {
      title: { tag: 'plain_text', content: head },
      template: done ? 'blue' : 'turquoise',
    },
    body: { elements },
  };
}

class TurnCard {
  constructor(chatId) { this.chatId = chatId; this.messageId = ''; }
  async start(cardJson) {
    const r = await sendCard(this.chatId, cardJson);
    const id = r?.messageId || r?.data?.message_id;   // channel.send 返回 SendResult
    if (!id) throw new Error(r?.msg || 'send card failed');
    this.messageId = id;
    console.log(`[card] 已发送 chat=${this.chatId} msg=${this.messageId}`);
  }
  /** 整卡更新（工作态增量刷新 + 定稿）：im.message.patch 内联 JSON，审批卡同款路径 */
  update(cardJson) {
    return patchCard(this.messageId, cardJson);
  }
}

class ChatWorker {
  constructor(chatId) {
    this.chatId = chatId;
    this.queue = [];
    this.wake = null;
    this.ctx = null;
    this.sessionId = null;
    this.ready = false;
    this.dead = false;
    this.turnBuf = '';
    this.turnActive = false;
    this.lastPlanAt = 0;
    this.pendingPermission = null;
    this.askerAt = '';
    this.permCardId = '';
    this.lastAsker = '';
    this.turnCard = null;
    this.cardStart = null;
    this.segs = [];        // 卡片展示段（文字段 + 工具段）
    this.compact = false;  // 群聊精简卡片模式（runTurn 按 isGroup 设置）
    this.turnDone = null;
    this.lastPatchAt = 0;
    this.patchTimer = null;
    this.streamBroken = false;
    this.bypassed = false;
    this.idleTimer = null;
    this.resetIdle();

    this.child = spawn(ACP_BIN, [], {
      cwd: PROJECT_DIR,
      stdio: ['pipe', 'pipe', 'inherit'],
      env: process.env,
    });
    this.child.on('exit', (code, sig) => {
      const wasDead = this.dead;
      this.dead = true;
      workers.delete(this.chatId);
      if (!wasDead) {
        console.error(`[acp] worker exit chat=${this.chatId} code=${code} sig=${sig}`);
        sendText(this.chatId, '⚠️ Claude 进程已退出，下一条消息将自动重连已有会话（/attach 可换绑）').catch(() => {});
      }
    });
    this.run().catch(e => {
      console.error('[acp] connection error:', e?.message || e);
      this.dead = true;
      workers.delete(this.chatId);
    });
  }

  resetIdle() {
    clearTimeout(this.idleTimer);
    this.idleTimer = setTimeout(() => this.stop(), IDLE_MS);
  }

  async run() {
    const stream = acp.ndJsonStream(
      Writable.toWeb(this.child.stdin),
      Readable.toWeb(this.child.stdout),
    );
    await acp.client({ name: 'feishu-claude-bridge' })
      .onRequest(acp.methods.client.session.requestPermission, ctx => this.askPermission(ctx.params))
      .onNotification(acp.methods.client.session.update, ctx => this.onUpdate(ctx.params))
      .connectWith(stream, async (ctx) => {
        this.ctx = ctx;
        const init = await ctx.request(acp.methods.agent.initialize, {
          protocolVersion: acp.PROTOCOL_VERSION,
          clientInfo: { name: 'feishu-claude-bridge', version: '1.0.0' },
          clientCapabilities: {}, // 不代理 fs/terminal：Claude 用自身工具，危险操作走审批
        });

        // 只连接本机已存在的会话，永不 session/new：
        // 绑定过的用绑定的；没绑定且开了自动接取则用项目最近会话；都没有 → 提示 /attach
        if (!init.agentCapabilities?.loadSession) {
          await sendText(this.chatId, '⚠️ 当前 ACP 适配器不支持 session/load，无法接入已有会话。请升级 claude-code-acp。');
          this.dead = true;
          return;
        }
        reloadState();   // 读磁盘最新绑定（防止启动快照过期）
        const saved = state.sessions[this.chatId]?.sessionId;
        const target = saved
          || (AUTO_ATTACH_LATEST ? (listRecentSessions(PROJECT_DIR, 1)[0]?.id ?? '') : '');
        if (!target) {
          await sendText(this.chatId, AUTO_ATTACH_LATEST
            ? `📚 本飞书会话尚未绑定，且 ${PROJECT_DIR} 下没有已存在的 Claude Code 会话。\n请先在终端于该项目里跑一次 claude（产生会话记录），然后发 /attach 选择接入。`
            : `📚 本飞书会话尚未绑定。请发 /attach 选择要接入的会话（不带参数可列出 ${PROJECT_DIR} 的最近会话）。`);
          this.dead = true;
          return;
        }
        try {
          await ctx.request(acp.methods.agent.session.load, {
            sessionId: target, cwd: PROJECT_DIR, mcpServers: [],
          });
        } catch (e) {
          console.error(`[acp] session/load failed chat=${this.chatId}: ${e?.message || e}`);
          if (saved) {   // 清掉失效映射，避免下次消息继续 load 坏 id 死循环
            delete state.sessions[this.chatId];
            saveState();
          }
          await sendText(this.chatId,
            `⚠️ 接入会话 ${target} 失败：${String(e?.message || e).slice(0, 200)}\n` +
            '可能原因：会话不存在、或 CLAUDE_PROJECT_DIR 与会话所属目录不一致。请 /attach 重选。');
          this.dead = true;
          return;
        }
        this.sessionId = target;
        console.error(`[acp] session loaded chat=${this.chatId} session=${target}${saved ? '' : ' (auto-attach latest)'}`);
        state.sessions[this.chatId] = { ...state.sessions[this.chatId], sessionId: this.sessionId, updatedAt: Date.now() };
        saveState();
        if (BYPASS_PERMISSIONS) {
          try {
            await ctx.request(acp.methods.agent.session.setMode, {
              sessionId: this.sessionId, modeId: 'bypassPermissions',
            });
            this.bypassed = true;
            console.error(`[acp] bypassPermissions enabled chat=${this.chatId}`);
          } catch (e) {
            // root 运行且无 IS_SANDBOX 时会失败 → 保持 default，危险操作仍走审批卡片
            console.error('[acp] set bypassPermissions failed, fallback to approval mode:', e?.message || e);
          }
        }
        this.ready = true;

        // 主循环：串行消费该会话的消息队列
        for (;;) {
          const item = await this.nextItem();
          if (item === null) return;
          await this.runTurn(item);
        }
      });
    // connectWith 结束 = 连接关闭
    this.dead = true;
    workers.delete(this.chatId);
    this.child.kill('SIGTERM');
  }

  async runTurn({ text, context = '', messageId, openId, isGroup, watermark = 0, images = [], senderName = '' }) {
    this.turnActive = true;
    this.turnStartAt = Date.now();
    this.askerName = senderName;
    this.compact = isGroup && GROUP_COMPACT_CARD;   // 群聊精简卡片：少占屏，不刷走人的对话
    // 群聊上下文在回合真正开始时才按最新水位线增量拉取（上一回合 finally 已推进水位线）：
    // 排队中的 @ 不会重复带上一回合已经带过的消息
    let ctxImages = [];
    if (isGroup && !context) {
      const r = await fetchGroupContext(this.chatId, messageId, state.sessions[this.chatId]?.lastCtxTs ?? 0);
      context = r.text;
      watermark = r.watermark;
      ctxImages = r.images ?? [];
    }
    console.log(`[turn] ▶ chat=${this.chatId} text=${text.length}字 imgs=${images.length} ctx=${context ? `${context.length}字` : '无'}${ctxImages.length ? ` ctxImgs=${ctxImages.length}` : ''} group=${isGroup} 内容="${text.replace(/\s+/g, ' ').slice(0, 100)}"`);
    // 回复自动 @ 提问人（群聊+单聊都提醒；<at> 留空文案时飞书自动渲染姓名）
    this.askerAt = AT_ASKER ? atPrefix(openId) : '';

    // 👀 已收到（完成后换成 ✅）
    this.lastAsker = openId;
    this.turnCard = null;
    this.cardStart = null;
    this.segs = [];        // 卡片展示段：文字段 + 工具段（tool_call_update 原地改状态）
    this.usedTool = false;
    this.finalSegStart = 0;  // 最后一次工具调用之后的文字 = 最终答复段
    this.stats = { tools: 0, cmd: 0, read: 0, write: 0, edit: 0, del: 0, other: 0, otherNames: [] };
    this.headPending = true;   // 段首 #T 标题过滤状态（每次 tool_call 后重置）
    this.headBuf = '';
    // 卡片标题：工作态=提问预览，定稿换成 agent 的 #T 总结（非流式实体 header 可改）
    this.qPreview = String(text).replace(/\s+/g, ' ').trim().slice(0, 30) || 'Claude 回复';
    this.pushFrozen = false;   // 展示缓冲超限：停发流式回填，卡片仍可整卡定稿
    this.pushing = false;      // 防并发 patch（限流 230020 根因之一）
    this.rateLimitFails = 0;   // 连续限流计数，超限才停回填
    this.streamBroken = false;
    this.turnBuf = '';
    this.sawToolSinceText = false;   // 工具事件后又来了新叙述段 → 段间补 \n\n
    this.lastPatchAt = 0;
    this.turnDone = deferred();
    const eyeId = await addReaction(messageId, REACTION_RECEIVED);
    // 护栏：防止 Claude 用 Bash 直接调飞书 API 跨会话发消息（历史指令会被误执行）
    const rule = buildBridgeRule({
      concise: this.compact && GROUP_CONCISE_ANSWER,
      allowedImageDirs: ALLOWED_OUTBOUND_DIRS,
    });
    const who = senderName ? `（来自 ${senderName}）` : '';
    const promptText = rule + (context ? `${context}【当前 @ 你的消息${who}】\n${text}` : text);

    // 迟迟没有输出 → 先建流式卡片显示"思考中"
    const timer = THINKING_MS > 0 ? setTimeout(() => {
      if (this.turnActive && !this.turnCard && !this.streamBroken) this.ensureCard();
    }, THINKING_MS) : null;

    // 心跳：卡片已建但久无新内容（跑工具中）→ 重刷保活，防实体过期导致定稿失败
    this.heartbeatTimer = setInterval(() => {
      if (this.turnActive && this.turnCard && !this.streamBroken
          && Date.now() - this.lastPatchAt > CARD_HEARTBEAT_MS) {
        this.pushBody();
      }
    }, 15_000);

    try {
      const blocks = [{ type: 'text', text: promptText }];
      // 入站图片 → ACP image 块（适配器声明了 promptCapabilities.image）：
      // 当前消息的图片 + 群聊上下文里新带的图片（如先发图再 @ 机器人），按时间顺序，最多 4 张（保留最新的）
      const pendingImgs = [
        ...ctxImages,
        ...images.map(key => ({ messageId, imageKey: key })),
      ];
      const pickedImgs = pendingImgs.slice(-MAX_INBOUND_IMAGES);
      if (pickedImgs.length) {
        let failed = 0;
        for (const it of pickedImgs) {
          const img = await downloadImage(it.messageId, it.imageKey);
          if (img) blocks.push(img); else failed++;
        }
        if (failed) blocks[0].text += `\n（注：${failed} 张图片下载失败或格式/大小不支持）`;
        console.log(`[img] ${pickedImgs.length - failed}/${pickedImgs.length} 张随消息送入会话（当前消息 ${images.length} + 上下文 ${ctxImages.length}）`);
      }
      const promptReq = this.ctx.request(acp.methods.agent.session.prompt, {
        sessionId: this.sessionId,
        prompt: blocks,
      });
      // 保护：空闲超时——连续 N 分钟没有任何 update 活动才中断（长任务持续有输出不误杀）
      this.lastActivityAt = Date.now();
      let rejectIdle;
      const idleReject = new Promise((_, rej) => { rejectIdle = rej; });
      const idleTimer = setInterval(() => {
        if (this.pendingPermission) { this.lastActivityAt = Date.now(); return; }  // 等用户审批不算卡死
        if (Date.now() - this.lastActivityAt > TURN_TIMEOUT_MIN * 60_000) {
          clearInterval(idleTimer);
          console.error(`[turn] ✖ idle-timeout chat=${this.chatId} 静默 ${Math.round((Date.now() - this.lastActivityAt) / 1000)}s → 中断（长工具等待时可调大 TURN_TIMEOUT_MIN）`);
          rejectIdle(new Error(
            `回合连续 ${TURN_TIMEOUT_MIN} 分钟无活动，已中断（TURN_TIMEOUT_MIN 可调）。` +
            '若终端里 claude 正常而这里不行，多半是 bridge 进程缺 API 代理（在 .env 补 HTTPS_PROXY/ANTHROPIC_BASE_URL）'));
        }
      }, 10_000);
      let res;
      try {
        res = await Promise.race([promptReq, idleReject]);
      } finally {
        clearInterval(idleTimer);
        promptReq.catch(() => {});   // 超时后迟到的 rejection 不再冒泡
      }
      this.stopStreamPump();
      await removeReaction(messageId, eyeId);
      await addReaction(messageId, REACTION_DONE);
      const out = this.turnBuf.trim();
      // 最终答复段 = 最后一次工具调用之后的文字（工具间的叙述只留日志不上卡）
      const finalSeg = (this.usedTool ? this.turnBuf.slice(this.finalSegStart) : out).trim() || out;
      const noOut = `✅ 回合结束（${res?.stopReason ?? 'end_turn'}，无文本输出）`;
      const dur = ((Date.now() - this.turnStartAt) / 1000).toFixed(1);
      console.log(`[turn] ✔ chat=${this.chatId} stop=${res?.stopReason ?? '-'} ${dur}s out=${out.length}字 final=${finalSeg.length}字 tools=${this.stats.tools}`);
      const roster = state.roster?.[this.chatId] ?? {};
      const { title: agentTitle, body: segBodyRaw } = extractTitle(finalSeg);
      const segBody = stripTLines(segBodyRaw);   // 剥掉段中间漏网的 #T 行
      // #A 行动行 → 话题回复文案与 @ 对象（不上卡）
      const { body: segBodyNoAction, action } = extractActionLine(segBody);
      // 正文里的本地图片引用 → 剥离出来，卡片后单独发图片消息
      const { body: segBodyClean, images: outImages } = extractOutboundImages(segBodyNoAction, { projectDir: PROJECT_DIR });
      const stats = statsLine(this.stats);
      const cleanOut = stats ? `${stats}\n\n${segBodyClean}`.trim() : segBodyClean;
      const cardTitle = agentTitle || String(text).replace(/\s+/g, ' ').trim().slice(0, 30);
      console.log(`[card] 定稿标题: ${cardTitle} | 统计: ${stats || '无工具'}${outImages.length ? ` | 图片: ${outImages.length} 张` : ''}`);
      const noOutClean = noOut;
      // 定稿必须落在卡片上：patch 原卡（重试一次）→ 失败发新卡 → 全失败才文本兜底。
      // header 已可正常更新，正文不再重复 ✅ 标题行。
      // 群聊精简：正文只留答复，统计+耗时压到一行页脚；私聊保持 统计行+答复。
      const answer = stripAtNames(segBodyClean).trim() || (outImages.length ? '（图片见下方）' : noOutClean);
      const doneBody = this.compact ? answer : [stats, answer].filter(Boolean).join('\n\n');
      const finalCard = buildTurnCard({
        body: doneBody, title: cardTitle,
        footer: this.compact ? compactFooter(this.stats, dur) : `⏱ 本次回复耗时 ${dur}s`,
        done: true,
      });
      const deliveredMsg = await this.deliverCard(finalCard, this.turnCard);
      this.turnDone.resolve();
      if (deliveredMsg) {
        console.log(`[card] 定稿成功 msg=${deliveredMsg}`);
        // 卡片 @ 不了人 → 以"话题回复"形式挂在卡片下提醒：agent 可用 #A 行自定义文案与 @ 对象
        if (this.askerAt && (cleanOut || action)) {
          const reply = buildThreadReply({
            action, askerAt: this.askerAt, askerName: this.askerName, roster,
            bodyText: isGroup ? cleanOut : '',
          });
          if (reply.unresolved.length) console.warn(`[at] 花名册缺少 open_id，无法 @：${reply.unresolved.join('、')}`);
          if (reply.text) {
            const atText = reply.text;
            console.log(`[at] 话题回复提醒 → msg=${deliveredMsg} 内容="${atText.replace(/\s+/g, ' ').slice(0, 80)}"`);
            const replyTo = client.im.v1.message.reply({
              path: { message_id: deliveredMsg },
              data: {
                msg_type: 'text',
                content: JSON.stringify({ text: atText }),
                reply_in_thread: true,
              },
            });
            replyTo.then(
              () => console.log('[at] 话题回复成功'),
              (e) => {
                console.error('[at] 话题回复失败:', errInfo(e), '→ 退回普通消息');
                sendText(this.chatId, atText).catch(() => {});
              },
            );
          }
        }
      } else {
        console.error('[stream] 卡片定稿全部失败 → 降级为文本消息发送');
        const finalText = inlineMentions(this.askerAt + (cleanOut.trim() || noOutClean), roster);
        await sendChunks(this.chatId, finalText);
      }
      // 文字卡片/文本发完后再单独发图片消息（群聊私聊都支持）
      if (outImages.length) await sendOutboundImages(this.chatId, outImages);
    } catch (e) {
      this.stopStreamPump();
      this.cancel();   // 超时/异常都通知适配器中断，防 Claude 侧继续空转
      console.error(`[turn] ✖ chat=${this.chatId} ${((Date.now() - this.turnStartAt) / 1000).toFixed(1)}s err=${String(e?.message || e).slice(0, 500)}`);
      await removeReaction(messageId, eyeId);
      const errText = `⚠️ 回合失败: ${String(e?.message || e).slice(0, 300)}`;
      const errCard = buildTurnCard({ body: errText, title: '回复失败', done: true });
      const okMsg = await this.deliverCard(errCard, this.turnCard);
      if (okMsg) this.turnDone.resolve();
      else await sendText(this.chatId, errText);
    } finally {
      clearTimeout(timer);
      this.turnDone.resolve();   // 幂等：确保 producer 不悬挂
      this.turnActive = false;
      bumpCtxWatermark(this.chatId, watermark);   // 上下文已随本回合交付 → 推进水位线
    }
  }

  /** 工作态展示内容：私聊=叙述文字 + 工具行（⏳/✅/❌）；群聊精简=一行进度 */
  displayBody() {
    if (this.compact) return compactProgressLine(this.stats);
    return liveDisplay(renderSegments(this.segs));
  }

  /**
   * 定稿/失败态交付：结果必须落在卡片上。
   * patch 原卡（失败重试一次）→ 仍失败则发一张新卡承载 → 全失败返回 '' 由调用方文本兜底。
   * 返回实际承载内容的卡片消息 id。
   */
  async deliverCard(cardJson, existing) {
    if (existing?.messageId) {
      for (let i = 0; i < 2; i++) {
        try {
          await existing.update(cardJson);
          return existing.messageId;
        } catch (e) {
          console.error(`[card] 定稿 patch 失败(${i + 1}/2):`, errInfo(e));
          await new Promise(r => setTimeout(r, 2500));   // 限流(230020)需拉开间隔
        }
      }
    }
    try {
      const r = await sendCard(this.chatId, cardJson);
      const id = r?.messageId || r?.data?.message_id;
      if (!id) throw new Error(r?.msg || 'send final card failed');
      console.log(`[card] 原卡更新失败 → 已发新卡片承载最终内容 msg=${id}`);
      return id;
    } catch (e) {
      console.error('[card] 新卡片发送也失败:', errInfo(e));
      return '';
    }
  }

  /** 懒建本回合卡片；建卡失败 → streamBroken 停回填，定稿时 deliverCard 直接发新卡 */
  ensureCard() {
    if (this.turnCard || this.streamBroken) return;
    const tc = new TurnCard(this.chatId);
    this.turnCard = tc;
    this.cardStart = tc.start(buildTurnCard({ body: this.displayBody(), title: this.qPreview }))
      .then(() => { this.lastPatchAt = Date.now(); })
      .catch((e) => {
        if (this.turnCard === tc) this.turnCard = null;
        this.streamBroken = true;
        console.error('[card] 建卡失败:', errInfo(e));
      });
  }

  /** 增量刷新卡片。230020 限流 → 退避重试不中断；其他失败才停回填 */
  async pushBody() {
    if (this.streamBroken || this.pushFrozen || this.pushing) return;
    this.pushing = true;
    this.lastPatchAt = Date.now();   // 乐观计时：并发 chunk 期间不会重复触发（限流根因）
    if (!this.turnCard) this.ensureCard();
    await this.cardStart;
    try {
      if (!this.turnCard || this.streamBroken || this.pushFrozen) return;
      await this.turnCard.update(buildTurnCard({
        body: this.displayBody(), title: this.qPreview,
        footer: this.compact ? '' : (this.stats.tools ? `⏳ 已调用 ${this.stats.tools} 次工具` : '⏳ 正在生成…'),
      }));
      this.rateLimitFails = 0;
    } catch (e) {
      const info = errInfo(e);
      if (info.includes('230020')) {   // Update the single messages too frequently
        this.rateLimitFails++;
        if (this.rateLimitFails >= 8) {
          this.streamBroken = true;
          console.error('[card] 连续限流 8 次 → 停回填，定稿一次性上卡');
        } else {
          this.lastPatchAt = Date.now() + 3000;   // scheduleStreamPatch 据此退避
          console.warn('[card] 触发限流(230020) → 退避 3s 后继续');
        }
      } else {
        this.streamBroken = true;
        console.error('[card] 增量刷新失败(停回填，定稿走 patch/新卡):', info);
      }
    } finally {
      this.pushing = false;
    }
  }

  /** 节流刷新卡片 */
  scheduleStreamPatch() {
    if (this.streamBroken || this.pushFrozen) return;
    if (!this.compact && renderSegments(this.segs).length > 24000) {   // 展示内容超长 → 冻结回填，定稿整卡 PUT 兜底
      this.pushFrozen = true;
      console.log('[card] 展示内容超 24000 字 → 冻结回填，定稿时整卡替换');
      return;
    }
    const wait = STREAM_THROTTLE_MS - (Date.now() - this.lastPatchAt);
    if (wait <= 0) this.pushBody();
    else if (!this.patchTimer) this.patchTimer = setTimeout(() => { this.patchTimer = null; this.pushBody(); }, wait);
  }

  stopStreamPump() {
    clearTimeout(this.patchTimer);
    this.patchTimer = null;
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  onUpdate(p) {
    if (p.sessionId !== this.sessionId) return;
    this.lastActivityAt = Date.now();   // 任何 update 都视为活动，喂饱空闲超时
    const u = p.update;
    switch (u.sessionUpdate) {
      case 'agent_message_chunk': {
        if (u.content?.type !== 'text') break;
        let t = u.content.text;
        if (this.turnBuf && this.sawToolSinceText) this.turnBuf += '\n\n';   // 多段叙述防粘连
        this.sawToolSinceText = false;
        this.turnBuf += t;
        // 每段开头的 #T 标题行扣住不上卡（兼容前导空白、#T 跨 chunk 拆开）
        if (this.headPending) {
          this.headBuf += t;
          if (/^\s*#T[^\n]*$/.test(this.headBuf)) break;   // 标题行还没出换行，暂扣
          t = /^\s*#T/.test(this.headBuf) ? this.headBuf.replace(/^[^\n]*\n+/, '') : this.headBuf;
          this.headBuf = '';
          this.headPending = false;
        }
        if (t) {
          const last = this.segs[this.segs.length - 1];
          if (last && last.type === 'text') last.text += t;
          else this.segs.push({ type: 'text', text: t });
        }
        this.scheduleStreamPatch();
        break;
      }
      case 'tool_call': {
        this.sawToolSinceText = true;
        this.usedTool = true;
        this.finalSegStart = this.turnBuf.length;   // 此后的文字才是最终答复候选段
        this.headPending = true;                    // 新段开头重新过滤 #T 行
        this.headBuf = '';
        const full = String(u.title || u.kind || 'tool call').replace(/\s+/g, ' ').trim();
        // claude-code-acp 把一次 shell 执行拆成 Terminal + 反引号命令两条 tool_call → 合并成一行
        const last = this.segs[this.segs.length - 1];
        if (last && last.type === 'tool' && full.startsWith('`')
          && /^(terminal|command|shell|bash)$/i.test(last.title)) {
          last.title += ' ' + full;
          last.status = 'running';   // 命令还没跑完，Terminal 事件先 completed 也不算结束
          this.scheduleStreamPatch();
          break;
        }
        const title = full;   // 不截断：卡片有工具行窗口 + 总长冻结兜底
        this.stats.tools++;
        const bucket = classifyTool(title);
        this.stats[bucket]++;
        if (bucket === 'other') this.stats.otherNames.push(title.slice(0, 24));   // 定稿统计点名
        console.log(`[tool] #${this.stats.tools} ${full.slice(0, 500)}`);   // 日志放宽到 500 字
        this.segs.push({ type: 'tool', n: this.stats.tools, title, status: 'running' });
        this.scheduleStreamPatch();
        if (SHOW_TOOL_PROGRESS && this.streamBroken) sendText(this.chatId, `🔧 ${title}`).catch(() => {});
        break;
      }
      case 'tool_call_update': {
        this.sawToolSinceText = true;
        if (u.status === 'completed' || u.status === 'failed') {
          for (let i = this.segs.length - 1; i >= 0; i--) {
            const s = this.segs[i];
            if (s.type === 'tool' && s.status === 'running') { s.status = u.status; break; }
          }
          if (u.status === 'failed') console.log(`[tool] ✖ 工具失败: ${String(u.title || '').slice(0, 120)}`);
          this.scheduleStreamPatch();
        }
        break;
      }
      case 'plan': {
        this.sawToolSinceText = true;
        if (!SHOW_TOOL_PROGRESS) break;
        const now = Date.now();
        if (now - this.lastPlanAt < PLAN_THROTTLE_MS) break;
        this.lastPlanAt = now;
        const items = (u.entries ?? []).slice(0, 12).map(e =>
          `${e.status === 'completed' ? '☑' : e.status === 'in_progress' ? '▶' : '☐'} ${e.content}`
        ).join('\n');
        if (items) sendText(this.chatId, `📋 计划\n${items}`).catch(() => {});
        break;
      }
      case 'current_mode_update':
        // 适配器 plan 流程会把模式改成 default/acceptEdits（bypass 被静默解除）→ 重新断言。
        // 注意不干预 'plan'（Claude 正在规划时尊重 plan 模式，ExitPlanMode 时再恢复）
        if (BYPASS_PERMISSIONS && this.bypassed
            && u.currentModeId && u.currentModeId !== 'bypassPermissions' && u.currentModeId !== 'plan') {
          this.ctx.request(acp.methods.agent.session.setMode, {
            sessionId: this.sessionId, modeId: 'bypassPermissions',
          })
            .then(() => console.error(`[acp] bypass 重新生效（适配器曾切到 ${u.currentModeId}）`))
            .catch((e) => { this.bypassed = false; console.error('[acp] bypass 重设失败:', e?.message || e); });
        }
        break;
      default:
        break;
    }
  }

  askPermission(params) {
    const options = params.options ?? [];
    // bypass 模式下 ExitPlanMode 自动批准：适配器在 plan 流程里强制请求审批
    // （optionId 'plan' 是 ExitPlanMode 独有的选项，普通工具审批没有）
    if (BYPASS_PERMISSIONS && this.bypassed && options.some(o => o.optionId === 'plan')) {
      console.error('[acp] ExitPlanMode auto-approved (bypass)');
      return Promise.resolve({ outcome: { outcome: 'selected', optionId: 'acceptEdits' } });
    }
    const lines = options.map((o, i) => `${i + 1}. ${o.name}`);
    const title = params.toolCall?.title ?? '操作';
    const permId = (globalThis.crypto?.randomUUID?.() ?? String(Date.now())).replace(/-/g, '').slice(0, 8);
    const textFallback = () => sendText(this.chatId,
      `${this.askerAt ?? ''}🔐 需要审批: ${title}\n${lines.join('\n')}\n\n回复序号批准；0 / n = 拒绝`
    ).catch(() => {});

    return new Promise((resolve) => {
      let settled = false;
      const settle = (r, label) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.pendingPermission = null;
        resolve(r);
        if (this.permCardId) {
          const chosen = r.outcome?.optionId ? options.find(o => o.optionId === r.outcome.optionId) : null;
          patchCard(this.permCardId, buildSettledCard(title, options, chosen, label))
            .catch(() => sendText(this.chatId, label).catch(() => {}));
        }
      };
      const timer = setTimeout(() => settle({ outcome: { outcome: 'cancelled' } }, '⌛ 审批超时，已自动拒绝'), PERMISSION_TIMEOUT_MS);
      this.pendingPermission = {
        permId,
        options,
        resolve: (r, operatorOpenId) => {
          const sel = r.outcome?.optionId ? options.find(o => o.optionId === r.outcome.optionId) : null;
          const who = !operatorOpenId ? ''
            : operatorOpenId === this.lastAsker ? '提问人'
            : `成员 …${operatorOpenId.slice(-6)}`;
          settle(r, sel
            ? `${sel.kind?.startsWith('reject') ? '🚫' : '✅'} ${who} 已选择：${sel.name}`
            : '🚫 已拒绝');
        },
      };
      this.permCardId = '';
      if (CARD_PERMISSIONS) {
        sendCard(this.chatId, buildPermissionCard(permId, title, options))
          .then((res) => {
            const id = res?.messageId || res?.data?.message_id;   // channel.send 返回 SendResult
            if (!id) throw new Error(res?.msg || 'send card failed');
            this.permCardId = id;
          })
          .catch(() => textFallback());   // 卡片失败 → 编号文本兜底
      } else textFallback();
    });
  }

  deliver(item) {
    this.resetIdle();
    if (this.pendingPermission) {
      const decision = parsePermissionReply(item.text, this.pendingPermission.options);
      if (decision) { this.pendingPermission.resolve(decision); return; }
      // 非审批答复 → 当普通消息排队（回合会等审批，属正常串行）
    }
    this.queue.push(item);
    if (this.queue.length > 1) console.log(`[queue] chat=${this.chatId} 排队中 ${this.queue.length} 条`);
    this.wake?.();
  }

  cancel() {
    if (this.turnActive && this.ctx) {
      this.ctx.notify(acp.methods.agent.session.cancel, { sessionId: this.sessionId }).catch(() => {});
      return true;
    }
    return false;
  }

  nextItem() {
    if (this.queue.length) return Promise.resolve(this.queue.shift());
    return new Promise((res) => { this.wake = () => res(this.queue.shift() ?? null); });
  }

  stop() {
    this.pendingPermission?.resolve({ outcome: { outcome: 'cancelled' } });
    this.queue.push(null);
    this.wake?.();
    workers.delete(this.chatId);
  }
}

// ─── 事件处理与路由 ────────────────────────────────────────────────────
async function route(chatId, text, messageId, context, openId, isGroup, ctxWatermark, imageKeys = [], senderName = '') {
  const cmd = text.trim().toLowerCase();

  // /whoami 任何人可用（机主门控之前）——用于获取 open_id 填 OWNER_USERS/ALLOWED_USERS
  if (cmd === '/whoami' || cmd === '/id') {
    await sendText(chatId, `🪪 你的 open_id：${openId}\n本会话 chat_id：${chatId}\n\n填入 .env 的 OWNER_USERS（机主）或 ALLOWED_USERS（白名单）后重启生效`);
    return;
  }

  // 斜杠命令仅机主可执行；非机主静默忽略。普通 @ 消息所有人照常响应
  if (cmd.startsWith('/') && !canRunCommand(openId, OWNER_USERS)) return;

  // /attach 不需要活 worker：停旧的、换映射，下一条消息自然 resume 指定会话
  if (cmd === '/attach' || cmd.startsWith('/attach ')) {
    const arg = text.trim().split(/\s+/)[1] ?? '';
    if (!arg) {
      const recent = listRecentSessions(PROJECT_DIR, 5);
      if (!recent.length) {
        await sendText(chatId, `📚 未在 ~/.claude/projects 找到 ${PROJECT_DIR} 的会话记录（确认 CLAUDE_PROJECT_DIR 与终端跑 claude 的目录一致）`);
        return;
      }
      const lines = recent.map((s, i) => {
        const t = new Date(s.mtime).toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' });
        return `${i + 1}. ${s.id}\n   ${t}  ${s.preview || '(无摘要)'}`;
      });
      await sendText(chatId, `📚 项目最近会话（新→旧）：\n${lines.join('\n')}\n\n发 /attach <序号或uuid> 接入\n⚠️ 接入前确认终端 TUI 已退出，否则两边上下文会分叉`);
      return;
    }
    let sessionId = arg;
    if (/^\d+$/.test(arg)) {
      const s = listRecentSessions(PROJECT_DIR, 5)[parseInt(arg, 10) - 1];
      if (!s) { await sendText(chatId, '⚠️ 没有该序号，先单独发 /attach 查看列表'); return; }
      sessionId = s.id;
    }
    const w0 = workers.get(chatId);
    if (w0 && !w0.dead) w0.stop();
    state.sessions[chatId] = { ...state.sessions[chatId], sessionId, updatedAt: Date.now(), attached: true };
    saveState();
    await sendText(chatId, `✅ 已绑定会话 ${sessionId}\n下一条消息将 resume 该会话（需 TUI 已退出、CLAUDE_PROJECT_DIR 一致）`);
    return;
  }

  let w = workers.get(chatId);
  if (!w || w.dead || !w.ready) {
    if (w && !w.dead) { await sendText(chatId, '⏳ Claude 正在启动，请稍候再发一次'); return; }
    w = new ChatWorker(chatId);
    workers.set(chatId, w);
  }

  if (cmd === '/reset') {
    w.stop();
    delete state.sessions[chatId];
    saveState();
    await sendText(chatId, AUTO_ATTACH_LATEST
      ? '✅ 已解绑。下一条消息将自动接入本项目最近的已有会话（发 /attach 可手动指定）'
      : '✅ 已解绑。请发 /attach <序号或uuid> 选择要接入的会话');
    return;
  }
  if (cmd === '/cancel') {
    await sendText(chatId, w.cancel() ? '⏹ 已请求中断当前回合' : '（当前没有进行中的回合）');
    return;
  }
  if (cmd === '/status') {
    await sendText(chatId,
      `📊 Bridge 状态\n- worker: ${w.dead ? '已退出' : w.ready ? '运行中' : '启动中'}\n- session: ${w.sessionId ?? '-'}\n- 权限模式: ${w.bypassed ? 'bypassPermissions（免审批）' : 'default（危险操作走审批）'}\n- 项目目录: ${PROJECT_DIR}`);
    return;
  }
  w.deliver({ text, context, messageId, openId, isGroup, watermark: ctxWatermark, images: imageKeys, senderName });
}

function registerChannelHandlers() {
  channel.on('message', async (msg) => {
    try {
      const chatId = msg.chatId;
      const messageId = msg.messageId;
      if (!chatId || !messageId) return;
      if (isDuplicate(messageId)) return;
      if (msg.raw?.sender?.sender_type === 'bot') return;            // 防 bot 循环
      const openId = msg.senderId ?? '';
      console.log(`[in] ${msg.chatType} chat=${chatId} sender=${openId}${msg.senderName ? ` name=${msg.senderName}` : ''} type=${msg.rawContentType}${msg.mentionedBot ? ' @bot' : ''}`);
      if (msg.chatType === 'group') noteRoster(chatId, openId, msg.senderName);   // 花名册：供正文 @人名 解析
      if (ALLOWED_CHAT_IDS.size && !ALLOWED_CHAT_IDS.has(chatId)) return;
      if (ALLOWED_USERS.size && !ALLOWED_USERS.has(openId)) return;

      if (!['text', 'post', 'image'].includes(msg.rawContentType)) {
        await sendText(chatId, '目前支持文本、富文本和图片消息（文件请配文字说明）');
        return;
      }

      let text = stripMentions(msg.content || '');
      const imageKeys = extractImages(msg.rawContentType, msg.raw?.content);
      const isGroup = msg.chatType === 'group';
      if (isGroup && GROUP_REQUIRE_MENTION && !msg.mentionedBot) return;       // 不@不回复
      if (!text.trim() && !imageKeys.length) return;
      if (!text.trim()) text = '（用户发送了图片）';

      // 群聊上下文不在这里拉：交给 worker 在回合开始时按最新水位线拉（避免排队 @ 重复上下文）
      setImmediate(() => route(chatId, text, messageId, '', openId, isGroup, 0, imageKeys, msg.senderName).catch(e => console.error('[route]', e)));
    } catch (e) {
      console.error('[handler]', e);
    }
  });

  channel.on('cardAction', async (evt) => {
    try {
      const value = evt.action?.value ?? {};
      if (value.a !== 'perm') return;
      const w = workers.get(evt.chatId);
      const pp = w?.pendingPermission;
      if (!pp || pp.permId !== value.p) return;                       // 已处理/已超时 → 忽略
      const opt = pp.options.find(o => o.optionId === value.o);
      if (!opt) return;
      pp.resolve({ outcome: { outcome: 'selected', optionId: opt.optionId } }, evt.operator?.openId);
    } catch (e) {
      console.error('[card action]', e);
    }
  });

  channel.on('error', (e) => console.error('[channel error]', e?.code ?? '', e?.message ?? e));
}

// ─── 启动 ──────────────────────────────────────────────────────────────
async function boot() {
  if (!APP_ID || !APP_SECRET) {
    console.error('[FATAL] FEISHU_APP_ID / FEISHU_APP_SECRET 未配置（复制 .env.example 为 .env）');
    process.exit(1);
  }
  // 单实例守护（按实例名隔离）：同一飞书应用多连接会分流事件，导致绑定/审批状态错乱
  const pidFile = path.join(__dirname, INSTANCE_NAME === 'default' ? 'bridge.pid' : `bridge-${INSTANCE_NAME}.pid`);
  try {
    const other = parseInt(fs.readFileSync(pidFile, 'utf8').trim(), 10);
    if (other && other !== process.pid) {
      process.kill(other, 0);   // 不抛 = 进程还活着
      console.error(`[FATAL] 实例 ${INSTANCE_NAME} 已有另一个 bridge 在运行（pid=${other}）。同一飞书应用起多连接会分流事件。\n        先停掉它：kill ${other}（或 npm run stop:bg），再重新启动`);
      process.exit(1);
    }
  } catch { /* pid 文件不存在或进程已死 → 残留文件，继续启动 */ }
  fs.writeFileSync(pidFile, String(process.pid));
  channel = createLarkChannel({
    appId: APP_ID,
    appSecret: APP_SECRET,
    domain: DOMAIN === 'lark' ? Lark.Domain.Lark : Lark.Domain.Feishu,
    transport: 'websocket',
    includeRawEvent: true,
    safety: {
      dedup: { ttl: 600000 },                 // 事件重复投递去重（含 cardAction）
      chatQueue: { enabled: true },           // 按 chat 串行入站，防并发踩踏
      staleMessageWindowMs: 120000,           // 忽略断线期间积压的 >2 分钟旧消息
    },
    outbound: {
      textChunkLimit: CHUNK_LIMIT,            // 长文本自动分块
      streamThrottleMs: STREAM_THROTTLE_MS,   // 流式回填节流
      streamMaxElementChars: 20000,           // 元素超限自动换新卡片（官方限制 ~30000）
      allowedFileDirs: ALLOWED_OUTBOUND_DIRS, // SDK 侧 realpath 白名单（防符号链接逃逸）
    },
    loggerLevel: Lark.LoggerLevel.info,
    logger: {   // 过滤掉无处理器的已读回执 warn（message_read 事件无需处理）
      trace: () => {},
      debug: () => {},
      info: (...a) => console.log(...a),
      warn: (...a) => { if (!a.some(x => String(x).includes('message_read_v1'))) console.warn(...a); },
      error: (...a) => console.error(...a),
    },
  });
  client = channel.rawClient;
  registerChannelHandlers();
  await channel.connect();   // 握手成功才 resolve
  console.log(`[OK] Feishu <-> Claude Code ACP bridge started (app=${APP_ID}, project=${PROJECT_DIR})`);
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    console.log(`[bye] ${sig}: stopping ${workers.size} worker(s)`);
    for (const w of workers.values()) w.stop();
    try {
      fs.rmSync(path.join(__dirname, INSTANCE_NAME === 'default' ? 'bridge.pid' : `bridge-${INSTANCE_NAME}.pid`), { force: true });
    } catch { /* ignore */ }
    setTimeout(() => process.exit(0), 1000);
  });
}

// ─── 自测（node bridge.js --selftest，借鉴参考实现的 selftest 模式） ──
function runSelfTest() {
  const ok = (name, cond) => { if (!cond) throw new Error(`selftest failed: ${name}`); console.log(`[OK] ${name}`); };

  ok('chunk: short text single part', chunkText('hello', 4000).length === 1);
  const long = Array.from({ length: 50 }, (_, i) => `line ${i} ${'x'.repeat(50)}`).join('\n');
  const parts = chunkText(long, 200);
  ok('chunk: all parts under limit', parts.every(p => p.length <= 200));
  ok('chunk: content preserved', parts.join('\n') === long);
  ok('chunk: single long line hard split', chunkText('y'.repeat(500), 100).every(p => p.length === 100));

  ok('extract text', extractInboundText({ message_type: 'text', content: JSON.stringify({ text: 'hi' }) }) === 'hi');
  const post = { message_type: 'post', content: JSON.stringify({
    title: 'T', content: [[{ tag: 'text', text: 'a1' }, { tag: 'text', text: 'a2' }], [{ tag: 'a', text: 'link', href: 'http://x' }]] }) };
  ok('extract post flatten', extractInboundText(post) === 'T\na1a2\nlink');
  ok('extract bad json empty', extractInboundText({ message_type: 'text', content: 'not-json' }) === '');

  ok('img: image msg', JSON.stringify(extractImages('image', JSON.stringify({ image_key: 'img_v2_a' }))) === '["img_v2_a"]');
  ok('img: post mixed', JSON.stringify(extractImages('post', JSON.stringify({
    content: [[{ tag: 'text', text: '看这个报错' }, { tag: 'img', image_key: 'img_1' }], [{ tag: 'img', image_key: 'img_2' }]],
  }))) === '["img_1","img_2"]');
  ok('img: text none', extractImages('text', JSON.stringify({ text: 'hi' })).length === 0);
  ok('img: bad json none', extractImages('image', 'not-json').length === 0);

  ok('strip mentions', stripMentions('@_user_1 帮我看看 @_user_2 代码') === '帮我看看 代码');

  const ctxItems = [  // message.list 返回时间倒序
    { message_id: 'om_new', msg_type: 'text', sender: { id: 'ou_a', sender_type: 'user', sender_name: '张三' },
      body: { content: JSON.stringify({ text: '最新问题' }) } },
    { message_id: 'om_cur', msg_type: 'text', sender: { id: 'ou_b', sender_type: 'user', sender_name: '李四' },
      body: { content: JSON.stringify({ text: '@_user_1 当前这条要排除' }) } },
    { message_id: 'om_bot', msg_type: 'text', sender: { id: 'cli_x', sender_type: 'app' },
      body: { content: JSON.stringify({ text: '机器人自己的话' }) } },
    { message_id: 'om_old', msg_type: 'text', sender: { id: 'ou_c', sender_type: 'user', sender_name: '王五' },
      body: { content: JSON.stringify({ text: '最早讨论' }) }, deleted: false },
    { message_id: 'om_del', msg_type: 'text', sender: { id: 'ou_d', sender_type: 'user' },
      body: { content: '{}' }, deleted: true },
    { message_id: 'om_img', msg_type: 'image', sender: { id: 'ou_e', sender_type: 'user', sender_name: '赵六' },
      body: { content: JSON.stringify({ image_key: 'img_x' }) } },
  ];
  const ctx = formatGroupContext(ctxItems, 'om_cur');
  ok('ctx: excludes current message', !ctx.includes('当前这条要排除'));
  ok('ctx: skips bot own messages', !ctx.includes('机器人自己的话'));
  ok('ctx: skips deleted', !ctx.includes('om_del'));
  ok('ctx: chronological order', ctx.indexOf('最早讨论') < ctx.indexOf('最新问题'));
  ok('ctx: image placeholder', ctx.includes('[image]'));
  ok('ctx: empty items -> empty string', formatGroupContext([], 'x') === '');
  const ctxImgs = collectContextImages(ctxItems, 'om_cur');
  ok('ctx: collects images from history in order (skips current/bot/deleted)',
    ctxImgs.length === 1 && ctxImgs[0].messageId === 'om_img' && ctxImgs[0].imageKey === 'img_x');
  const postItem = { message_id: 'om_post', msg_type: 'post', sender: { id: 'ou_f', sender_type: 'user', sender_name: '钱七' },
    body: { content: JSON.stringify({ content: [[{ tag: 'text', text: '看下这个报错' }, { tag: 'img', image_key: 'img_p1' }], [{ tag: 'img', image_key: 'img_p2' }]] }) } };
  ok('ctx: post text+images marker & collection',
    formatGroupContext([postItem], 'x').includes('看下这个报错 [图片×2]')
    && collectContextImages([postItem], 'x').map(i => i.imageKey).join(',') === 'img_p1,img_p2');

  const opts = [{ optionId: 'allow', name: '允许' }, { optionId: 'deny', name: '拒绝' }];
  ok('perm reply "1" -> first option', parsePermissionReply('1', opts).outcome.optionId === 'allow');
  ok('perm reply "2" -> second option', parsePermissionReply('2', opts).outcome.optionId === 'deny');
  ok('perm reply "0" -> cancelled', parsePermissionReply('0', opts).outcome.outcome === 'cancelled');
  ok('perm reply "n" -> cancelled', parsePermissionReply('n', opts).outcome.outcome === 'cancelled');
  ok('perm reply text -> null (queue it)', parsePermissionReply('顺便问下别的', opts) === null);

  ok('outbound allowlist blocks by default', isAllowedOutboundPath('/etc/passwd', []) === false);
  ok('outbound allowlist allows inside dir', isAllowedOutboundPath('/tmp/out/a.png', ['/tmp/out']) === true);
  ok('outbound allowlist blocks outside dir', isAllowedOutboundPath('/tmp/other/a.png', ['/tmp/out']) === false);

  ok('dedup works', (() => { isDuplicate('om_1'); return isDuplicate('om_1'); })());

  ok('slugify path', slugify('/home/root/projects/repos/demo-app') === '-home-root-projects-repos-demo-app');
  ok('slugify dots/underscore', slugify('/Users/y/.my_proj') === '-Users-y--my-proj');
  const userLine = JSON.stringify({ type: 'user', message: { content: '帮我修复登录接口的 500 错误，日志在 /tmp/x.log' } });
  const toolLine = JSON.stringify({ type: 'user', message: { content: [{ type: 'tool_result', content: 'ok' }] } });
  const cmdLine = JSON.stringify({ type: 'user', message: { content: '<command-name>/status</command-name>' } });
  ok('preview: plain user text', parseSessionPreview(userLine).startsWith('帮我修复登录接口'));
  ok('preview: skips tool_result', parseSessionPreview(toolLine) === '');
  ok('preview: skips command echo', parseSessionPreview(cmdLine) === '');
  ok('preview: bad json empty', parseSessionPreview('not-json') === '');
  ok('at prefix', atPrefix('ou_1').includes('<at user_id="ou_1">') && atPrefix('') === '');

  const opts2 = [
    { kind: 'allow_always', name: 'Always Allow', optionId: 'allow_always' },
    { kind: 'allow_once', name: 'Allow', optionId: 'allow' },
    { kind: 'reject_once', name: 'Reject', optionId: 'reject' },
  ];
  const card = buildPermissionCard('p123', 'npm run test', opts2);
  const btns = card.body.elements.filter(el => el.tag === 'button');
  ok('card: schema 2.0', card.schema === '2.0');
  ok('card: one button per option', btns.length === 3);
  ok('card: allow_once is primary', btns[1].type === 'primary_filled');
  ok('card: reject is danger', btns[2].type === 'danger');
  ok('card: callback value carries perm+option', btns[0].behaviors[0].value.p === 'p123' && btns[0].behaviors[0].value.o === 'allow_always');
  const settled = buildSettledCard('npm run test', opts2, opts2[1], '✅ 提问人 已选择：Allow');
  ok('settled card: all buttons disabled', settled.body.elements.filter(el => el.tag === 'button').every(b => b.disabled === true));
  ok('settled card: marks chosen', settled.body.elements.some(el => el.text?.content?.includes('←')));

  // 回合卡片：非流式实体 + 节流整卡 PUT（header 可更新）
  const tc1 = buildTurnCard({ body: '答案**加粗**\n\n> 🔧 npm test\n\n继续说明', title: '帮我修一下漏斗' });
  ok('turncard: single markdown element', tc1.body.elements.length === 1
    && tc1.body.elements[0].element_id === 'stream_md' && tc1.body.elements[0].content.includes('加粗'));
  ok('turncard: non-streaming entity, header = question preview', tc1.config.streaming_mode === false
    && tc1.header.title.content === '💭 帮我修一下漏斗');
  const tc2 = buildTurnCard({ body: 'x', footer: '⏱ 本次回复耗时 3.2s', done: true });
  ok('turncard: finalized done header + markdown footer (no note tag)', tc2.config.streaming_mode === false
    && tc2.header.title.content.includes('完成')
    && tc2.body.elements.some(e => e.tag === 'hr')
    && tc2.body.elements.some(e => e.tag === 'markdown' && e.content.includes('耗时'))
    && !tc2.body.elements.some(e => e.tag === 'note'));
  const tc3 = buildTurnCard({});
  ok('turncard: empty body shows thinking', tc3.body.elements[0].content.includes('思考中'));
  const tc4 = buildTurnCard({ body: 'x', title: '补充指标口径说明', done: true });
  ok('turncard: agent title in header', tc4.header.title.content === '✅ 补充指标口径说明'
    && tc4.config.summary.content.includes('补充指标口径'));
  const rs = renderSegments([
    { type: 'text', text: '先看代码' },
    { type: 'tool', n: 1, title: 'Read file: a.ts', status: 'completed' },
    { type: 'tool', n: 2, title: 'Run command: npm test', status: 'failed' },
    { type: 'tool', n: 3, title: 'Edit file: b.ts', status: 'running' },
    { type: 'text', text: '   ' },
    { type: 'text', text: '最终答复' },
  ]);
  ok('renderSegments: tool quote lines with status', rs.includes('> ✅ 🔧 #1 Read file')
    && rs.includes('> ❌ 🔧 #2 Run command') && rs.includes('> ⏳ 🔧 #3 Edit file'));
  ok('renderSegments: order kept, blank text dropped',
    rs.indexOf('先看代码') < rs.indexOf('#1') && rs.indexOf('#3') < rs.indexOf('最终答复') && !rs.includes('\n   \n'));
  const many = [];
  for (let i = 1; i <= 20; i++) many.push({ type: 'tool', n: i, title: `t${i}`, status: 'completed' });
  const win = renderSegments(many);
  ok('renderSegments: collapses tool lines beyond window', win.includes('前 8 次工具调用已折叠')
    && !win.includes('#1 t1') && !win.includes('#8 t8') && win.includes('#9 t9') && win.includes('#20 t20')
    && renderSegments(many, { maxTools: 100 }) === many.map(s => `> ✅ 🔧 #${s.n} ${s.title}`).join('\n\n'));
  const et1 = extractTitle('#T 修复漏斗激活配置\n\n正文第一行\n第二段');
  ok('extractTitle: parses and strips', et1.title === '修复漏斗激活配置' && et1.body === '正文第一行\n第二段');
  const et2 = extractTitle('没有标题行的普通回复');
  ok('extractTitle: absent → empty title', et2.title === '' && et2.body === '没有标题行的普通回复');
  const et3 = extractTitle('#T 这个标题超过了三十个字符的限制所以应该被截断处理所以需要更长的文本内容才能触发截断逻辑验证\n正文');
  ok('extractTitle: long title capped at 30', et3.title.length === 30);
  ok('liveDisplay: empty shows thinking, else passthrough', liveDisplay('') === '💭 思考中…'
    && liveDisplay('  ').trim() === '💭 思考中…' && liveDisplay('普通正文').trim() === '普通正文');
  ok('errInfo: extracts feishu code/msg', errInfo({ response: { data: { code: 9502, msg: 'rate limit' } } }) === 'code=9502 msg=rate limit'
    && errInfo(new Error('boom')) === 'boom');
  ok('classifyTool: buckets', classifyTool('Run command: npm test') === 'cmd'
    && classifyTool('Terminal') === 'cmd'
    && classifyTool('`git diff --stat prod main`') === 'cmd'
    && classifyTool('`cd /Users/x && npx tsc --noEmit') === 'cmd'
    && classifyTool('`sleep 150; jcli job history x') === 'cmd'
    && classifyTool('Write to file: a.ts') === 'write' && classifyTool('Edit file: b.ts') === 'edit'
    && classifyTool('Delete file: c.ts') === 'del' && classifyTool('Read File') === 'read'
    && classifyTool('Grep: TODO') === 'read' && classifyTool('Web Search') === 'read'
    && classifyTool('Mystery Tool') === 'other');
  ok('statsLine: only non-zero buckets', statsLine({ tools: 0 }) === ''
    && statsLine({ tools: 12, cmd: 8, read: 3, write: 2, edit: 0, del: 1, other: 0 }) === '🔨 本次 12 次工具调用 · 8 命令 · 3 读取 · 2 写文件 · 1 删文件');
  ok('statsLine: names the other bucket', statsLine({ tools: 5, cmd: 4, other: 1, otherNames: ['Task'] }) === '🔨 本次 5 次工具调用 · 4 命令 · 1 其他（Task）'
    && statsLine({ tools: 7, cmd: 4, other: 3, otherNames: ['Task', 'Agent', 'Web'] }) === '🔨 本次 7 次工具调用 · 4 命令 · 3 其他（Task、Agent、Web）'
    && statsLine({ tools: 8, cmd: 4, other: 4, otherNames: ['Task', 'Agent', 'Web', 'MCP'] }) === '🔨 本次 8 次工具调用 · 4 命令 · 4 其他（Task、Agent、Web 等）');
  ok('compact card: one-line progress + footer stats', compactProgressLine({ tools: 0 }) === '⏳ 正在处理…'
    && compactProgressLine({ tools: 5 }) === '⏳ 正在处理…（已调用 5 次工具）'
    && compactFooter({ tools: 0 }, '3.2') === '⏱ 本次回复耗时 3.2s'
    && compactFooter({ tools: 5, cmd: 5 }, '189.0') === '🔨 本次 5 次工具调用 · 5 命令 · ⏱ 189.0s');
  ok('bridge rule: concise constraint only in compact group mode',
    buildBridgeRule().includes('#T') && !buildBridgeRule().includes('回复要精简')
    && buildBridgeRule({ concise: true }).includes('回复要精简')
    && buildBridgeRule({ concise: true }).includes('300 字'));
  ok('bridge rule: image hint only when allowed dirs configured',
    !buildBridgeRule().includes('【发图片】')
    && buildBridgeRule({ allowedImageDirs: ['/tmp/out'] }).includes('【发图片】')
    && buildBridgeRule({ allowedImageDirs: ['/tmp/out'] }).includes('/tmp/out'));
  const ei = extractOutboundImages('已经改好了\n\n![改动说明](/tmp/shot.png)\n\n其余说明', { projectDir: '/proj' });
  ok('extractOutboundImages: strips markdown refs and resolves paths',
    ei.body === '已经改好了\n\n其余说明' && ei.images.length === 1 && ei.images[0].alt === '改动说明'
    && ei.images[0].path === '/tmp/shot.png'
    && extractOutboundImages('见 ![图](shots/a.png)', { projectDir: '/proj' }).images[0].path === '/proj/shots/a.png'
    && extractOutboundImages('没有图片').images.length === 0);
  ok('stripImageRefs: removes markdown image syntax for card display',
    stripImageRefs('文字 ![alt](/a.png) 继续') === '文字  继续'
    && renderSegments([{ type: 'text', text: '改完了\n![x](/tmp/a.png)' }]).trim() === '改完了');
  const imgDir = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-img-'));
  const imgFile = path.join(imgDir, 'a.png');
  fs.writeFileSync(imgFile, Buffer.from([0x89, 0x50, 0x4e, 0x47]));
  fs.writeFileSync(path.join(imgDir, 'a.txt'), 'x');
  ok('validateOutboundImage: allowlist + ext + existence',
    validateOutboundImage(imgFile, [imgDir]).ok === true
    && validateOutboundImage(imgFile, []).ok === false
    && validateOutboundImage(imgFile, [path.join(imgDir, 'nope')]).ok === false
    && validateOutboundImage(path.join(imgDir, 'a.txt'), [imgDir]).ok === false
    && validateOutboundImage(path.join(imgDir, 'missing.png'), [imgDir]).ok === false);
  fs.rmSync(imgDir, { recursive: true, force: true });
  ok('stripTLines: removes #T lines anywhere', stripTLines('先看代码\n#T 本次任务概括\n\n正文') === '先看代码\n正文'
    && stripTLines('普通回复') === '普通回复'
    && renderSegments([{ type: 'text', text: '叙述\n#T 漏网标题\n答复' }]) === '叙述\n答复');
  ok('stripAtNames: removes @names but keeps emails/versions',
    stripAtNames('请 @李梓衍 @吴尚格 确认') === '请 确认'
    && stripAtNames('联系 dev@corp.com 或 v2@3 都不动') === '联系 dev@corp.com 或 v2@3 都不动'
    && renderSegments([{ type: 'text', text: '收尾 @张三 负责' }]) === '收尾 负责');
  ok('bridge rule: #A thread-reply convention advertised', buildBridgeRule().includes('#A'));
  const al1 = extractActionLine('正文第一段\n\n#A @李四 代码已改完，请 review');
  ok('extractActionLine: strips #A line and keeps action text',
    al1.body === '正文第一段' && al1.action === '@李四 代码已改完，请 review');
  const al2 = extractActionLine('只有正文');
  ok('extractActionLine: absent → action empty', al2.body === '只有正文' && al2.action === '');
  ok('stripActionLines: #A line hidden from card display',
    stripActionLines('正文\n#A 请给方向\n') === '正文\n'
    && renderSegments([{ type: 'text', text: '正文\n#A 请给方向' }]).trim() === '正文');
  const rosterT = { 张三: 'ou_zhang', 李四: 'ou_li' };
  const tr1 = buildThreadReply({ action: '@李四 代码已改完，请 review', askerAt: '<at user_id="ou_zhang"></at>\n', roster: rosterT });
  ok('buildThreadReply: #A names override asker', tr1.text === '<at user_id="ou_li">李四</at> 代码已改完，请 review'
    && tr1.targets.length === 1 && tr1.targets[0].id === 'ou_li');
  const tr2 = buildThreadReply({ action: '报告已出，请给方向', askerAt: '<at user_id="ou_zhang"></at>\n', roster: rosterT });
  ok('buildThreadReply: no mention in #A → defaults to asker', tr2.text === '<at user_id="ou_zhang"></at> 报告已出，请给方向');
  const tr3 = buildThreadReply({ action: '@王五 请确认', askerAt: '<at user_id="ou_zhang"></at>\n', roster: rosterT });
  ok('buildThreadReply: unknown name falls back to asker and reports unresolved',
    tr3.text === '<at user_id="ou_zhang"></at> 请确认' && tr3.unresolved.length === 1 && tr3.unresolved[0] === '王五');
  const tr4 = buildThreadReply({ askerAt: '<at user_id="ou_zhang"></at>\n', askerName: '张三', roster: rosterT, bodyText: '已处理 @李四' });
  ok('buildThreadReply: no #A → legacy fallback text + body mentions',
    tr4.text === '<at user_id="ou_zhang"></at> <at user_id="ou_li">李四</at> 回复已完成，见上方卡片');

  const nested = { event: { token: 't1', operator: { open_id: 'ou_x' }, action: { tag: 'button', value: { a: 'perm', p: 'p1', o: 'allow' } }, context: { open_message_id: 'om_1', open_chat_id: 'oc_1' } }, event_id: 'ev1' };
  const ne = normalizeCardEvent(nested);
  ok('card evt: nested form', ne.token === 't1' && ne.chatId === 'oc_1' && ne.value.o === 'allow' && ne.operatorOpenId === 'ou_x');
  const flat = { event_id: 'ev2', token: 't2', message_id: 'om_2', chat_id: 'oc_2', operator_id: 'ou_y', action_tag: 'button', action_value: JSON.stringify({ a: 'perm', p: 'p2', o: 'reject' }) };
  const fe = normalizeCardEvent(flat);
  ok('card evt: flat form + json string value', fe.chatId === 'oc_2' && fe.value.a === 'perm' && fe.value.o === 'reject');
  ok('card evt: unknown action_value -> null', normalizeCardEvent({ action_value: 'not-json' }).value === null);

  ok('watermark: max create_time', maxCreateTime([
    { create_time: '1700000001000' }, { create_time: '1700000003000' }, { create_time: '1700000002000' },
  ]) === 1700000003000);
  ok('watermark: empty/invalid safe', maxCreateTime([]) === 0 && maxCreateTime([{ create_time: 'x' }]) === 0);

  // start_time 参数单位是秒，水位线是毫秒 → 必须换算（230001 回归）
  ok('startParam: ms → sec', toStartParam(1700000003000, 1700000999) === '1700000004');
  ok('startParam: sec passthrough', toStartParam(1700000003, 1700000999) === '1700000004');
  ok('startParam: 0 → empty', toStartParam(0) === '');
  ok('startParam: future ms → empty', toStartParam(Date.now() + 3600_000) === '');
  ok('startParam: future sec → empty', toStartParam(Math.floor(Date.now() / 1000) + 3600) === '');

  ok('mention: han names', JSON.stringify(findMentionNames('辛苦 @宇轩 验证，也 @张三2 看下；邮箱 a@b.com 不算')) === '["宇轩","张三2"]');
  ok('mention: dedup', findMentionNames('@宇轩 x @宇轩').length === 1);
  ok('mention: inline replace', inlineMentions('请 @宇轩 验证', { 宇轩: 'ou_abc' }) === '请 <at user_id="ou_abc">宇轩</at> 验证');
  ok('mention: unknown kept', inlineMentions('请 @路人 验证', { 宇轩: 'ou_abc' }) === '请 @路人 验证');
  ok('mention: at tag untouched', inlineMentions('<at user_id="ou_x"></at> hi', { 宇轩: 'ou_abc' }).includes('<at user_id="ou_x">'));

  const d = deferred();
  let resolvedCount = 0;
  d.promise.then(() => { resolvedCount++; });
  d.resolve();
  d.resolve();   // 幂等，不应抛
  ok('deferred: idempotent resolve', typeof d.promise.then === 'function');

  ok('owner: empty set allows all', canRunCommand('ou_any', new Set()) === true);
  ok('owner: owner allowed', canRunCommand('ou_me', new Set(['ou_me'])) === true);
  ok('owner: others blocked', canRunCommand('ou_other', new Set(['ou_me'])) === false);
  console.log('[OK] all selftests passed');
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isSelftest) {
  runSelfTest();
} else if (isMain) {
  boot().catch((e) => { console.error('[FATAL] channel connect failed:', e?.message || e); process.exit(1); });
}
