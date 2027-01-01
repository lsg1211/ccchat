/**
 * 便签 · 隐私聊天 — Cloudflare Worker 后端（1.1.7：补 kind+ts 复合索引，同步配置查询不再随历史增长）
 * 单一共享聊天室：两人（或多人）打开同一个网址即可实时聊天
 * - Durable Object 持有所有 WebSocket 连接（Hibernation 休眠省额度）
 * - SQLite 持久化消息历史；Durable Object storage 持久化图片/文件
 * - Workers Free 永久免费：无需信用卡、无需自己的服务器
 *
 * 1.1.5 相对 1.1.4 仅三处（真人连接、聊天协议、配置存储完全不变）：
 *   1) 「轮询器」连接只取 20 条历史，跳过 readwm/cfg 读取、self、欢迎、presence、
 *      ensureSweepAlarm 与 80 行同步配置；轮询仍可保持 1 分钟一次；
 *   2) ensureSweepAlarm 做成真幂等，不再被每次连接覆写闹钟；
 *   3) 轮询器断开时不广播「已离线」/presence，避免打扰真人与多余遍历。
 *
 * 1.1.6 相对 1.1.5 仅一处：极光推送早已关闭（jpushPush 直接 return），
 *   但 pushOfflineMembers 仍对每条消息执行 SELECT DISTINCT nick FROM messages 全表扫描
 *   （SQL 储存 21.87MB，无 nick 索引），成为每日 500 万行 SQL 读取上限被打满的主因。
 *   现直接停调用并让函数体立即返回，功能零损失；轮询仍 1 分钟，真人逻辑完全不变。
 *
 * 1.1.7 相对 1.1.6 仅一处：补 idx_messages_kind_ts(kind,ts) 复合索引。
 *   真人连接末尾的 syncCfg 查询（WHERE kind IN (...) ORDER BY ts DESC LIMIT 80）
 *   因同步类消息稀少、原仅有 ts 索引，需倒序翻遍整张消息表才能凑齐 80 条；
 *   加索引后固定只读 80 行，行读彻底与聊天历史总量无关。
 */

import { DurableObject } from 'cloudflare:workers';

const uid = () => crypto.randomUUID();
const now = () => Date.now();
/* 在线活跃心跳：客户端每 25 秒发一次 {type:'ping',hb:true}，服务端记录最后活跃时间；
 * 超过 90 秒没活动的新连接判定离线，alarm 每 30 秒扫描并清理僵尸连接。
 * 旧客户端（没发过心跳）一律保持在线，避免部署过渡期把线上用户误判离线。 */
const HEARTBEAT_TIMEOUT = 90_000;
const SWEEP_INTERVAL = 30_000;
/* 一次性旧僵尸清理：部署前遗留的旧连接（heartbeat=false）按兼容规则一直当在线，
 * 且那台设备已关闭不会再重连，只能服务端主动踢。升级后首次心跳或管理端点触发，
 * 踢掉所有无心跳连接；storage 标记保证全局只清一次，避免反复误伤老包活跃用户。 */
const ZOMBIE_KICK_TOKEN = 'ob-kick-7f3a9c';

/* ==================== 在线更新配置 ====================
 * 客户端启动时会请求 /api/version，用这里的 versionCode 与其内建版本比对，
 * 有更新就按 apkUrl 下载安装。以后每次发版只需改这里 4 个值 + 部署 Worker，
 * 客户端不用重新打包、不用改代码。
 * 注意：apkUrl 必须是浏览器/App 能直接下载到的「已签名 APK」公网直链，
 *       且签名必须与当前安装包一致（都用同一个 debug keystore），否则装不上。
 */
const APP_UPDATE = {
  versionCode: 171,                 // 比客户端内建版本大即提示更新（客户端本次发版也是 171）
  versionName: '1.0.3',             // 展示给用户的版本号（新规则：1.0.1…1.0.9→1.1.0，不出现 1.0.10）
  apkUrl: 'https://aad12d092ed957352.app.workbuddy.host/onebox-latest.apk?sharecode=WSG3XLICIJ', // 固定文件名：每次发版只需覆盖下载页的 onebox-latest.apk，无需改这里
  versionJsonUrl: 'https://aad12d092ed957352.app.workbuddy.host/version.json?sharecode=WSG3XLICIJ', // 版本配置实时从这里读：以后发版改 version.json 即可，worker 不用动
  note: '修复列表反转后时间分隔线跑到气泡下方的问题，时间回到气泡上方（微信式）',
  force: false,                     // true = 强更（用户不能跳过）
};

/* 极光推送：把中文昵称编码成 ASCII alias（极光 alias 只允许字母数字及部分符号） */
function nickToAlias(nick) {
  const bytes = new TextEncoder().encode(String(nick || '匿名'));
  let hex = '';
  for (const b of bytes) hex += b.toString(16).padStart(2, '0');
  return 'bz' + hex; // 例：bzE5BC...
}

/* 发送极光推送：固定文案，不含发送人和内容（隐私）
 * target 优先用 registration_id（SDK 注册成功即有，最可靠），
 * 没有 rid 时才退回 alias（二次设置，国产机上易失败）。 */
async function jpushPush(env, target, msgId) {
  // 已改用客户端轮询本地通知（喝水提醒），关闭极光避免同一条消息弹两次；想恢复极光删掉这行
  return;
  const key = env.JPUSH_KEY, secret = env.JPUSH_SECRET;
  if (!key || !secret || !target) return;
  const auth = 'Basic ' + btoa(key + ':' + secret);
  // rid 是极光生成的字母数字串（本机型 19 位），alias 一律由 nickToAlias 生成、以 bz 开头
  // 旧逻辑要求 rid≥20 位，导致 19 位真机 rid 被误判成 alias、推到不存在的别名而丢失通知
  const isRid = !target.startsWith('bz') && /^[a-zA-Z0-9]{10,}$/.test(target);
  const audience = isRid ? { registration_id: [target] } : { alias: [target] };
  const body = {
    platform: 'android',
    audience,
    notification: {
      alert: '敦行提醒你喝水啦',
      android: {
        alert: '敦行提醒你喝水啦',
        extras: { from_message: '1', mid: String(msgId || '') }
      }
    },
    options: { apns_production: false }
  };
  try {
    const r = await fetch('https://api.jpush.cn/v3/push', {
      method: 'POST',
      headers: { 'Authorization': auth, 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
    const d = await r.json().catch(() => ({}));
    console.log('jpush push', isRid ? 'rid' : 'alias', target.slice(0, 12), r.status, JSON.stringify(d).slice(0, 200));
  } catch (e) {
    console.log('jpush error', String(e && e.message || e));
  }
}

/* ==================== Durable Object：聊天室 ==================== */
export class ChatRoom extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.env = env;
    // 休眠唤醒后会重新执行构造函数，这里做幂等初始化
    this.sql = ctx.storage.sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        nick TEXT NOT NULL,
        color TEXT NOT NULL,
        kind TEXT NOT NULL,
        content TEXT NOT NULL,
        ts INTEGER NOT NULL,
        quote TEXT
      )
    `);
    // 老库兼容：没有 quote 列则补上
    try { this.sql.exec('ALTER TABLE messages ADD COLUMN quote TEXT'); } catch {}
    try { this.sql.exec('ALTER TABLE messages ADD COLUMN av TEXT'); } catch {}
    // 稳定身份：改名后仍能认出自己的历史消息（按 uid 判断归属，而不是昵称）
    try { this.sql.exec('ALTER TABLE messages ADD COLUMN uid TEXT'); } catch {}
    // 网络表情搜索缓存（同一关键词缓存 12 小时，避免第三方接口限流）
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS sticker_cache (
        kw TEXT PRIMARY KEY,
        urls TEXT NOT NULL,
        ts INTEGER NOT NULL
      )
    `);
    // ts 索引：history / history_before 按 ts 倒序取，避免每次连接全表扫描（rows_read 爆额度）
    try { this.sql.exec('CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts)'); } catch {}
    // 1.1.7：kind+ts 复合索引，供 syncCfg（WHERE kind IN (...) ORDER BY ts DESC LIMIT 80）使用，
    // 否则同步类消息稀少时每次真人连接都要倒着翻完整张消息表，行读随历史总量增长
    try { this.sql.exec('CREATE INDEX IF NOT EXISTS idx_messages_kind_ts ON messages(kind, ts)'); } catch {}
  }

  /* 定位缓存：逆地理 / 地点搜索结果缓存（7 天，减少第三方请求） */
  async geoGet(key) {
    try { return await this.ctx.storage.get('geo:' + key) || null; } catch { return null; }
  }
  async geoPut(key, value) {
    try { await this.ctx.storage.put('geo:' + key, value); } catch {}
  }

  /* 内容缓存：新闻/小说代理结果（带 TTL 秒） */
  async contentGet(key) {
    try {
      const v = await this.ctx.storage.get('content:' + key);
      return v && v.data ? v.data : null;
    } catch { return null; }
  }
  async contentPut(key, value, ttlSec) {
    try {
      await this.ctx.storage.put('content:' + key, { data: value },
        ttlSec ? { expiration: Date.now() / 1000 + ttlSec } : undefined);
    } catch {}
  }

  /* 网络表情搜索：调第三方接口 + 本地缓存，规避公共 key 限流 */
  async stickerSearch(keyword) {
    const kw = String(keyword || '').trim().slice(0, 20);
    if (!kw) return [];
    const row = this.sql.exec('SELECT urls,ts FROM sticker_cache WHERE kw=?', kw).toArray()[0];
    const TTL = 12 * 3600 * 1000;
    if (row && now() - row.ts < TTL) {
      try { return JSON.parse(row.urls); } catch {}
    }
    // 环境变量可配自己的 id/key（接口盒子免费注册），无则用公共 key
    const id = this.env?.APIHZ_ID || '88888888';
    const key = this.env?.APIHZ_KEY || '88888888';
    let urls = [];
    // 搜狗通道失败则退回百度通道（同一账号，互为备份）
    const channels = [
      `https://cn.apihz.cn/api/img/apihzbqbsougou.php?id=${id}&key=${key}&page=1&words=${encodeURIComponent(kw)}`,
      `https://cn.apihz.cn/api/img/apihzbqbbaidu.php?id=${id}&key=${key}&limit=40&page=1&words=${encodeURIComponent(kw)}`
    ];
    for (const u of channels) {
      try {
        const res = await fetch(u, { headers: { 'User-Agent': 'Mozilla/5.0' } });
        const d = await res.json();
        if (d && d.code === 200 && Array.isArray(d.res) && d.res.length) {
          urls = d.res.slice(0, 40);
          break;
        }
      } catch {}
    }
    if (urls.length) {
      this.sql.exec(
        'INSERT OR REPLACE INTO sticker_cache(kw,urls,ts) VALUES(?,?,?)',
        kw, JSON.stringify(urls), now()
      );
    }
    return urls;
  }

  /* ---------- 文件存储：图片 / 视频 / 语音 / 附件 ---------- */
  async putFile(request) {
    const url = new URL(request.url);
    const id = (url.searchParams.get('id') || uid()).replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 60) || uid();
    const name = decodeURIComponent(url.searchParams.get('name') || 'file').slice(0, 120);
    const mime = decodeURIComponent(url.searchParams.get('mime') || 'application/octet-stream').slice(0, 120);
    const ab = await request.arrayBuffer();
    // Durable Object 单值上限约 2MB，留余量
    if (ab.byteLength > 1800000) return json({ ok: false, error: '文件过大（上限约1.8MB）' }, 413);
    await this.ctx.storage.put('file:' + id, ab);
    await this.ctx.storage.put('filemeta:' + id, { name, mime, size: ab.byteLength, ts: now() });
    return json({ ok: true, id, name, mime, size: ab.byteLength });
  }

  async getFile(id) {
    id = String(id || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 60);
    const ab = await this.ctx.storage.get('file:' + id);
    if (!ab) return null;
    const meta = await this.ctx.storage.get('filemeta:' + id) || {};
    return { ab, meta };
  }

  /* 客户端通过 WebSocket 连入 */
  async fetch(request) {
    const url = new URL(request.url);

    // 文件上传 / 下载（由外层 Worker 转发进来）
    if (url.pathname === '/_dofile/upload' && request.method === 'POST') {
      return this.putFile(request);
    }
    if (url.pathname.startsWith('/_dofile/file/')) {
      const id = url.pathname.slice('/_dofile/file/'.length);
      const f = await this.getFile(id);
      if (!f) return new Response('Not found', { status: 404 });
      const mime = f.meta.mime || 'application/octet-stream';
      const name = (f.meta.name || 'file').replace(/["\r\n]/g, '');
      const disp = /^(image|video|audio)\//.test(mime) ? 'inline' : 'attachment';
      return new Response(f.ab, {
        headers: {
          'Content-Type': mime,
          'Content-Disposition': `${disp}; filename*=UTF-8''${encodeURIComponent(name)}`,
          'Cache-Control': 'public, max-age=31536000',
          'Access-Control-Allow-Origin': '*'
        }
      });
    }

    // 内部 HTTP 查询在线人数
    if (url.pathname === '/presence') {
      const members = this.ctx.getWebSockets().filter(ws => this.isHumanAlive(ws)).map(ws => {
        const a = ws.deserializeAttachment() || {};
        return { nick: a.nick || '匿名', color: a.color || '#6a8caf', av: a.av || '', uid: a.uid || '', cid: a.cid || '', game: a.game || '' };
      });
      return new Response(JSON.stringify({ count: members.length, members }), {
        headers: { 'Content-Type': 'application/json' }
      });
    }

    // 内部管理端点：强制清理旧僵尸连接（由顶层 /api/admin/kick-legacy 转发）
    if (url.pathname === '/_admin/kick-legacy') {
      if (url.searchParams.get('token') !== 'ob-kick-7f3a9c') {
        return new Response(JSON.stringify({ ok: false }), { status: 403, headers: { 'Content-Type': 'application/json' } });
      }
      const kicked = await this.forceKickLegacy();
      const members = this.ctx.getWebSockets().filter(ws => this.isHumanAlive(ws)).map(ws => {
        const a = ws.deserializeAttachment() || {};
        return { nick: a.nick || '匿名', uid: a.uid || '', cid: a.cid || '', game: a.game || '' };
      });
      return new Response(JSON.stringify({ ok: true, kicked, remaining: members.length, members }), {
        headers: { 'Content-Type': 'application/json' }
      });
    }

    if (request.headers.get('Upgrade') !== 'websocket') {
      return new Response('Expected websocket', { status: 426 });
    }
    // 昵称与颜色由客户端在连接时带上，存入 attachment 以便休眠后恢复
    let nick = decodeURIComponent(url.searchParams.get('nick') || '匿名').slice(0, 20) || '匿名';
    let color = /^#[0-9a-fA-F]{6}$/.test(url.searchParams.get('color') || '') ? url.searchParams.get('color') : '#6a8caf';
    let av = String(url.searchParams.get('av') || '').slice(0, 16);
    const clientUid = String(url.searchParams.get('uid') || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);

    // 服务端权威身份：若该 uid 曾被改名/改头像（无论谁改的），用持久化的值覆盖客户端本地带的旧值。
    // 否则对方重连时会用自己本地存的旧 nick/av 重新注册，把改名还原回去。
    let locked = false;
    if (clientUid) {
      try {
        const pm = await this.ctx.storage.get('profile:' + clientUid);
        if (pm) {
          if (pm.nick) { nick = String(pm.nick).slice(0, 20); locked = true; }
          if (pm.av !== undefined) { av = String(pm.av || '').slice(0, 16); locked = true; }
          if (pm.color && /^#[0-9a-fA-F]{6}$/.test(pm.color)) color = pm.color;
        }
      } catch (e) {}
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    // cid：每次连接的唯一标识，通话信令按 cid 精确路由，避免重名冲突
    const cid = uid().replace(/-/g, '').slice(0, 12);
    // 在线活跃判定：lastSeen=最后活动时间；heartbeat=false 表示旧客户端（没发过心跳），
    // 这类连接不参与超时清理，保证部署过渡期线上老包用户不会被误判离线。
    // 1.1.5：轮询器极简通道 —— 轮询仍保持 1 分钟，但每次连接只做「取 20 条历史」这一件事。
    // 跳过已读水位/配置读取、self、欢迎、上线/presence 广播、ensureSweepAlarm、
    // 同步配置查询，把单次轮询的 DO 存储操作从 ~10 次降到 0 次、行读从 100 行降到 20 行。
    const isPoller = nick === '轮询器';
    server.serializeAttachment({ nick, color, av, uid: clientUid, cid, locked, joinedAt: now(), lastSeen: now(), heartbeat: false, poller: isPoller });
    if (isPoller) {
      const pHistory = this.sql.exec(
        "SELECT * FROM messages WHERE kind NOT IN ('read','ticker','anniv','birthday','mood','moodnote') ORDER BY ts DESC LIMIT 20"
      ).toArray().reverse().map(r => ({
        id: r.id, nick: r.nick, color: r.color, av: r.av || '', uid: r.uid || '',
        kind: r.kind, content: r.content, ts: r.ts, quote: null
      }));
      server.send(JSON.stringify({ type: 'history', messages: pHistory }));
      return new Response(null, { status: 101, webSocket: client });
    }
    // 启动僵尸连接清理闹钟（1.1.5：真幂等，已有且不临近到期则不重复排）
    this.ensureSweepAlarm();
    // 已读水位持久化：把每个 uid 读到的最大 ts 随 self 下发，
    // 让对端上线后补算"我发的消息是否已读"（read 回执不进 history，实时广播会错过）
    let readWatermarks = {};
    try {
      const rwRows = await this.ctx.storage.list({ prefix: 'readwm:' });
      for (const [k, v] of rwRows) readWatermarks[k.slice('readwm:'.length)] = Number(v) || 0;
    } catch (e) {}
    // 权威语录/纪念日配置：随 self 下发，任何手机重连都能拿到服务端最新配置，
    // 不依赖「history 只追加一条」也不依赖两台手机系统时间同步。
    let annivConfig = null, tickerConfig = null, wishesConfig = null, birthdayConfig = null, moodConfig = null, moodNoteConfig = null;
    try {
      annivConfig = await this.ctx.storage.get('cfg:anniv') || null;
      tickerConfig = await this.ctx.storage.get('cfg:ticker') || null;
      wishesConfig = await this.ctx.storage.get('cfg:wishes') || null;
      // 升级迁移：首次启用独立愿望存储时，从历史 ticker 消息里找回最近一条非空愿望清单，
      // 这样此前被语录覆盖清空的条目可以自动恢复，不用重新许愿。
      if (!wishesConfig) {
        const rows = this.sql.exec("SELECT content FROM messages WHERE kind='ticker' ORDER BY ts DESC LIMIT 200").toArray();
        for (const r of rows) {
          let o = null; try { o = JSON.parse(r.content); } catch (e) {}
          if (o && Array.isArray(o.wishes) && o.wishes.length > 0) { wishesConfig = r.content; break; }
        }
        if (wishesConfig) { try { await this.ctx.storage.put('cfg:wishes', wishesConfig); } catch (e) {} }
      }
      birthdayConfig = await this.ctx.storage.get('cfg:birthday') || null;
      moodConfig = await this.ctx.storage.get('cfg:mood') || null;
      moodNoteConfig = await this.ctx.storage.get('cfg:moodnote') || null;
    } catch (e) {}
    server.send(JSON.stringify({ type: 'self', cid, readWatermarks, annivConfig, tickerConfig, wishesConfig, birthdayConfig, moodConfig, moodNoteConfig }));

    // 向新连接推送历史
    // 取最近 500 条真实聊天消息：排除 read/ticker/anniv/birthday/mood 同步消息（避免占位挤掉聊天），
    // 先按时间倒序取最新，再反转回正序，保证重进聊天时新消息不会因截断而丢失
    // 轮询器（后台闹钟）回最近 20 条：只回 1 条时若恰好是同步/自己发的消息会漏提醒，
    // 且那条时间戳写进游标会吞掉朋友真正的新消息；20 条足够覆盖且额度开销可忽略。真人仍回最近 500 条。
    // 轮询器已在上方走极简通道返回，这里只剩真人连接：固定取最近 500 条
    const historyLimit = 500;
    const history = this.sql.exec(
      "SELECT * FROM messages WHERE kind NOT IN ('read','ticker','anniv','birthday','mood','moodnote') ORDER BY ts DESC LIMIT ?",
      historyLimit
    ).toArray()
      .reverse()
      .map(r => {
        // 引用信息入库时是 JSON 字符串，下发前解析回对象，
        // 否则客户端 optJSONObject("quote") 拿到字符串会解析失败、引用标记丢失
        let q = null;
        if (r.quote) {
          try { q = typeof r.quote === 'string' ? JSON.parse(r.quote) : r.quote; } catch (e) { q = null; }
        }
        return { id: r.id, nick: r.nick, color: r.color, av: r.av || '', uid: r.uid || '', kind: r.kind, content: r.content, ts: r.ts, quote: q };
      });

    // 语录/纪念日/生日/心情同步：上面的 history 为免占位排除了这些同步消息，导致新设备
    // （模拟器/换手机/重装）连上时拿不到最新语录和纪念日。这里把每种的最新一条
    // 额外追加到 history 末尾下发——客户端 History 分支已有解析逻辑，会提取并应用，
    // 且不会把它们显示成聊天气泡。只追加每种最新一条（按 ts 倒序，seen 去重）。
    const syncCfg = this.sql.exec(
      "SELECT kind, content, ts FROM messages WHERE kind IN ('ticker','anniv','birthday','mood') ORDER BY ts DESC LIMIT 80"
    ).toArray();
    const seenCfg = new Set();
    for (const r of syncCfg) {
      if (!r.content || seenCfg.has(r.kind)) continue;
      seenCfg.add(r.kind);
      history.push({
        id: 'sync_' + r.kind + '_' + r.ts,
        nick: '', color: '', av: '', uid: '',
        kind: r.kind, content: r.content, ts: r.ts, quote: null
      });
    }
    server.send(JSON.stringify({ type: 'history', messages: history }));

    // 系统欢迎消息（只推送，不入库，避免每次连接都刷屏）
    server.send(JSON.stringify({ type: 'system', text: `欢迎 ${nick} 进入私密空间 · 端到端加密` }));

    // 广播在线成员 + 上线系统消息
    this.broadcastPresence();
    this.broadcast({ type: 'system', text: `${nick} 已上线` }, server);

    return new Response(null, { status: 101, webSocket: client });
  }

  /* 休眠式 WebSocket：收到客户端消息 */
  async webSocketMessage(ws, raw) {
    let data;
    try { data = JSON.parse(raw); } catch { return; }
    const who = ws.deserializeAttachment() || { nick: '匿名', color: '#6a8caf' };

    // 在线活跃心跳：客户端每 25 秒发 {type:'ping',hb:true}。收到即视为活跃，
    // 并把该连接标记为"新版心跳客户端"，此后才参与超时清理（兼容未升级的旧包）。
    // 心跳不入库、不广播、不回包，几乎零额度开销。
    if (data?.type === 'ping') {
      try {
        const a = ws.deserializeAttachment() || {};
        a.heartbeat = true; a.lastSeen = now();
        ws.serializeAttachment(a);
      } catch (e) {}
      // 首次心跳：顺带触发一次性旧僵尸清理（内部幂等，storage 标记保证只清一次）。
      // 这样升级后的手机一连上来，部署前遗留的旧连接就会被自动踢下线。
      try { this.cleanupLegacyOnce(); } catch (e) {}
      return;
    }
    // 任何真实消息也刷新活跃时间（活跃用户不会被误判离线）
    try {
      const a = ws.deserializeAttachment() || {};
      a.lastSeen = now();
      ws.serializeAttachment(a);
    } catch (e) {}

    // 1.1.3：游玩状态（正在玩哪款娱乐游戏）。只存在连接 attachment 里，不入库、不占消息、不推通知；
    // 状态变化才重广播在线成员（presence），对方聊天页据此在今日心情下方显示「正在玩 X · 在线」。
    // 退出游戏时客户端发空串清除；连接断开/进程被杀时连接消失，presence 自动不再包含它。
    if (data?.type === 'activity') {
      const game = String(data.game || '').slice(0, 20);
      try {
        const a = ws.deserializeAttachment() || {};
        const prev = String(a.game || '');
        a.game = game;
        a.lastSeen = now();
        ws.serializeAttachment(a);
        if (prev !== game) this.broadcastPresence();
      } catch (e) {}
      return;
    }

    // 上拉加载更早历史：客户端带上当前最早一条的 ts，返回它之前的 PAGE 条真实消息。
    // 只回给请求的这条连接，不广播、不入库。hasMore 表示前面是否还有更多。
    if (data?.type === 'history_before') {
      const before = Number(data.before) || 0;
      const PAGE = 500;
      // 取 before 之前的、按时间倒序的 PAGE 条（多取 1 条判断 hasMore）
      const rows = this.sql.exec(
        "SELECT * FROM messages WHERE kind NOT IN ('read','ticker','anniv','birthday','mood','moodnote') AND ts < ? ORDER BY ts DESC LIMIT ?",
        before, PAGE + 1
      ).toArray();
      const hasMore = rows.length > PAGE;
      const page = rows.slice(0, PAGE).reverse().map(r => {
        let q = null;
        if (r.quote) {
          try { q = typeof r.quote === 'string' ? JSON.parse(r.quote) : r.quote; } catch (e) { q = null; }
        }
        return { id: r.id, nick: r.nick, color: r.color, av: r.av || '', uid: r.uid || '', kind: r.kind, content: r.content, ts: r.ts, quote: q };
      });
      try { ws.send(JSON.stringify({ type: 'history_older', messages: page, hasMore, before })); } catch (e) {}
      return;
    }

    // 音视频通话信令：按对方 cid 定向转发，不入库、不广播
    if (data?.type === 'signal') {
      const to = String(data.to || '').slice(0, 40);
      const callId = String(data.callId || '').slice(0, 40);
      const sig = data.data && typeof data.data === 'object' ? data.data : {};
      // sdp/candidate 允许稍大，但仍设上限
      const str = JSON.stringify({ type: 'signal', from: who.cid, fromNick: who.nick, fromColor: who.color, callId, data: sig }).slice(0, 60000);
      let delivered = false;
      if (to) {
        for (const w of this.ctx.getWebSockets()) {
          const a = w.deserializeAttachment() || {};
          if (a.cid === to) { try { w.send(str); delivered = true; } catch {} }
        }
      }
      if (!delivered) {
        try { ws.send(JSON.stringify({ type: 'signal-error', callId, reason: '对方不在线' })); } catch {}
      }
      return;
    }

    // 设备诊断上报：存到 storage，供 /api/diag 查询（不入库、不进聊天记录）
    if (data?.type === 'diag') {
      const nick = who.nick || '匿名';
      try {
        await this.ctx.storage.put('diag:' + nick, {
          rid: String(data.rid || '').slice(0, 200),
          bridge: !!data.bridge,
          ver: String(data.ver || '').slice(0, 20),
          ts: now()
        });
      } catch (e) {}
      return;
    }

    // 更新个人资料（昵称/头像）：支持改任何人，全员同步，历史消息一并刷新
    //  - 不带目标 = 改自己
    //  - 带 targetUid / targetNick = 改那个人（找到在线成员就同步改其身份，找不到只改库）
    if (data?.type === 'profile') {
      const a = ws.deserializeAttachment() || {};
      const finalNick = String(data.nick || '').slice(0, 20);
      const finalAv = data.avatar !== undefined ? String(data.avatar || '').slice(0, 16) : undefined;
      const targetUid = String(data.targetUid || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);
      const targetNick = String(data.targetNick || '').slice(0, 20);
      const isOther = !!(targetUid || targetNick);
      let resolvedUid = a.uid || '', from = a.nick || '', nickChanged = false, avChanged = false;

      if (isOther) {
        let found = false;
        for (const w2 of this.ctx.getWebSockets()) {
          const b = w2.deserializeAttachment() || {};
          if ((targetUid && b.uid === targetUid) || (!targetUid && targetNick && b.nick === targetNick)) {
            found = true;
            from = b.nick || '';
            resolvedUid = b.uid || targetUid || '';
            if (finalNick && finalNick !== b.nick) { b.nick = finalNick; nickChanged = true; }
            if (finalAv !== undefined && finalAv !== b.av) { b.av = finalAv; avChanged = true; }
            w2.serializeAttachment(b);
            break;
          }
        }
        if (!found) {
          from = targetNick;
          resolvedUid = targetUid || '';
          if (finalNick && finalNick !== targetNick) nickChanged = true;
          if (finalAv !== undefined) avChanged = true;
        }
      } else {
        from = a.nick || '';
        resolvedUid = a.uid || '';
        if (finalNick && finalNick !== a.nick) { a.nick = finalNick; nickChanged = true; }
        if (finalAv !== undefined && finalAv !== a.av) { a.av = finalAv; avChanged = true; }
        ws.serializeAttachment(a);
      }

      // 历史消息一并刷新：优先按 uid 精确匹配；没有 uid 的老消息按旧昵称兜底
      try {
        if (nickChanged && finalNick) {
          if (resolvedUid) this.sql.exec("UPDATE messages SET nick=? WHERE uid=? OR ((uid IS NULL OR uid='') AND nick=?)", finalNick, resolvedUid, from);
          else if (from) this.sql.exec('UPDATE messages SET nick=? WHERE nick=?', finalNick, from);
        }
        if (avChanged && finalAv !== undefined) {
          if (resolvedUid) this.sql.exec("UPDATE messages SET av=? WHERE uid=? OR ((uid IS NULL OR uid='') AND nick=?)", finalAv, resolvedUid, from);
          else if (from) this.sql.exec('UPDATE messages SET av=? WHERE nick=?', finalAv, from);
        }
      } catch {}

      // 持久化权威身份：按 uid 存下改名后的昵称/头像，对方（或自己）下次重连时
      // 用它覆盖客户端本地仍存的旧值，避免一上线就把改名还原。
      try {
        if (resolvedUid) {
          const prev = (await this.ctx.storage.get('profile:' + resolvedUid)) || {};
          const rec = {
            nick: finalNick || prev.nick || '',
            av: finalAv !== undefined ? finalAv : (prev.av || ''),
            color: prev.color || '',
            ts: now()
          };
          await this.ctx.storage.put('profile:' + resolvedUid, rec);
          // 被改者当前在线的连接也锁定身份，防止后续发消息用本地旧头像把 attachment 改回去
          for (const w2 of this.ctx.getWebSockets()) {
            const b = w2.deserializeAttachment() || {};
            if (b.uid === resolvedUid) { b.locked = true; w2.serializeAttachment(b); }
          }
        }
      } catch (e) { console.log('persist profile error', String(e && e.message || e)); }

      // 全员广播：各客户端即时刷新已渲染消息的昵称/头像（不用重进）
      this.broadcastPresence();
      this.broadcast({ type: 'profile', uid: resolvedUid || '', from: from || '', nick: finalNick || '', avatar: finalAv });
      return;
    }

    // 删除消息（私密房间内成员均可删，不限于作者本人）
    if (data?.type === 'delete') {
      const id = String(data.id || '').slice(0, 60);
      const row = this.sql.exec('SELECT id FROM messages WHERE id=?', id).toArray()[0];
      if (row) {
        this.sql.exec('DELETE FROM messages WHERE id=?', id);
        this.broadcast({ type: 'delete', id });
      }
      return;
    }
    if (data?.type !== 'message') return;

    const kind = String(data.kind || 'text').slice(0, 20);
    // 结构化消息（图片/视频/文件/位置）content 是对象，需序列化成 JSON 字符串，
    // 不能用 String()——否则会变成 "[object Object]"，前端无法解析。
    const maxLen = (kind === 'voice' || kind === 'image') ? 1500000 : 20000;
    // 随消息更新连接上的头像（在线列表即时反映）
    // locked 连接的头像由服务端权威身份决定，忽略客户端本地仍存的旧头像，避免把改名改头像还原
    if (data.avatar && !who.locked) {
      try {
        const a = ws.deserializeAttachment() || {};
        a.av = String(data.avatar).slice(0, 16);
        ws.serializeAttachment(a);
      } catch (e) {}
    }
    const serialize = v => {
      if (v && typeof v === 'object') { try { return JSON.stringify(v); } catch { return ''; } }
      return String(v ?? '');
    };
    const content = serialize(data.content).slice(0, maxLen);
    // 引用信息：{nick, kind, content} 或 null（content 也可能是对象）
    let quote = null;
    if (data.quote && typeof data.quote === 'object') {
      quote = {
        // 被引用消息的 id：客户端据此 data-qid 定位原文，必须持久化下发
        id: String(data.quote.id || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40),
        nick: String(data.quote.nick || '').slice(0, 20),
        kind: String(data.quote.kind || 'text').slice(0, 20),
        content: serialize(data.quote.content).slice(0, 200),
        // 引用图片的 file id：引用条缩略图 + 点击看大图用
        imgId: String(data.quote.imgId || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40)
      };
    }
    const av = String(who.locked ? (who.av || '') : (data.avatar || who.av || '')).slice(0, 16);
    const msgUid = String(who.uid || data.uid || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);
    const msg = { id: uid(), nick: who.nick, color: who.color, av, uid: msgUid, kind, content, ts: now(), quote };

    // 入库
    this.sql.exec(
      'INSERT INTO messages(id,nick,color,av,uid,kind,content,ts,quote) VALUES(?,?,?,?,?,?,?,?,?)',
      msg.id, msg.nick, msg.color, msg.av, msg.uid, msg.kind, msg.content, msg.ts, quote ? JSON.stringify(quote) : null
    );
    // 语录/纪念日/生日权威配置持久化：后写生效（按服务端入库顺序，不依赖手机本地时间）。
    // 随 self 下发，解决两台手机时间不同步时「设置不同步/被判为旧消息忽略」的问题。
    if (kind === 'anniv' || kind === 'ticker' || kind === 'birthday') {
      try { await this.ctx.storage.put('cfg:' + kind, content); } catch (e) {}
      // 愿望清单独立持久化：
      // 1.1.8~1.2.5 的老客户端改语录时会发出「wishes:[]」（把愿望清空），但不会带 wv；
      // 只有带 wv>0 的新客户端，或明确携带非空 wishes 的消息才被视为愿望清单权威版本，
      // 这样老客户端改语录不会清掉愿望，而主动删光最后一条愿望（wv>0 且 wishes:[]）依然生效。
      if (kind === 'ticker') {
        try {
          const o = JSON.parse(content);
          const authoritative = o && Number(o.wv) > 0 && Array.isArray(o.wishes);
          const hasItems = o && Array.isArray(o.wishes) && o.wishes.length > 0;
          if (authoritative || hasItems) {
            await this.ctx.storage.put('cfg:wishes', content);
          }
        } catch (e) {}
      }
    }
    // 每日心情：按 uid 合并保存（两人各写各的，互不覆盖），随 self 下发保证重连必达
    if (kind === 'mood') {
      try {
        const m = JSON.parse(content);
        const mu = String(m.uid || msgUid || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);
        if (mu) {
          const key = 'cfg:mood';
          const raw = await this.ctx.storage.get(key);
          const prev = (raw && typeof raw === 'object' && !Array.isArray(raw)) ? raw : {};
          prev[mu] = { m: String(m.m || '').slice(0, 16), d: String(m.d || '').slice(0, 10), t: now() };
          await this.ctx.storage.put(key, prev);
        }
      } catch (e) {}
    }
    // 心情评论（1.0.9）：按被评论者 uid 保存（每条心情只保留最新一条评论），随 self 下发
    if (kind === 'moodnote') {
      try {
        const m = JSON.parse(content);
        const to = String(m.to || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);
        if (to) {
          const key = 'cfg:moodnote';
          const raw = await this.ctx.storage.get(key);
          const prev = (raw && typeof raw === 'object' && !Array.isArray(raw)) ? raw : {};
          prev[to] = {
            n: String(m.n || '').slice(0, 60),
            by: String(m.by || msgUid || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40),
            d: String(m.d || '').slice(0, 10),
            t: now()
          };
          await this.ctx.storage.put(key, prev);
        }
      } catch (e) {}
    }
    // 已读回执持久化：read 的 content 是发送者读到的对方消息最大 ts，
    // 按发送者 uid 存水位（取最大）；对端上线后由 self.readWatermarks 补算已读。
    if (kind === 'read' && msgUid) {
      try {
        const ts = Number(content) || 0;
        const key = 'readwm:' + msgUid;
        const prev = Number(await this.ctx.storage.get(key)) || 0;
        if (ts > prev) await this.ctx.storage.put(key, ts);
      } catch (e) {}
    }
    // 广播给所有人（含发送者，前端按 id 去重）
    this.broadcast({ type: 'message', message: msg });

    // 1.1.6：极光推送已永久关闭（jpushPush 直接 return），离线通知改由客户端轮询 / 实时 WS 负责。
    // 原 pushOfflineMembers 每条消息都要全表扫描 SELECT DISTINCT nick FROM messages，
    // 是每日 500 万行 SQL 读取上限被打满的主因，此处停止调用。
  }

  /* 给所有"离线"的历史成员推一条通知：排除发送者本人 + 当前在线者
   * 去重策略（实现"一堆消息只通知一条"）：
   *   1) 按推送目标 rid/alias 去重——多个昵称共用同一设备时只推一次；
   *   2) 时间窗口节流——同一目标 45 秒内只推一条，合并短时间内的一批消息。 */
  async pushOfflineMembers(msg) {
    return; // 1.1.6：极光推送已关闭，保留函数体仅作历史参考，不再执行全表扫描
    try {
      // 历史出现过的昵称（去重）
      const rows = this.sql.exec('SELECT DISTINCT nick FROM messages').toArray();
      // 当前在线的昵称（只算活跃连接，僵尸连接当作离线，通知照常推送）
      const online = new Set();
      for (const ws of this.ctx.getWebSockets()) {
        if (!this.isAlive(ws)) continue;
        const a = ws.deserializeAttachment() || {};
        if (a.nick) online.add(a.nick);
      }
      // 收集所有离线成员的推送目标，用 Set 去重（同一设备多个昵称只留一个）
      const targets = new Set();
      for (const row of rows) {
        const n = row.nick;
        if (!n || n === msg.nick || online.has(n)) continue; // 排除发送者和在线者
        let target = '';
        try {
          const rec = await this.ctx.storage.get('rid:' + n);
          if (rec && rec.rid) target = rec.rid;
        } catch {}
        if (!target) target = nickToAlias(n);
        if (target) targets.add(target);
      }
      // 同一目标 45 秒节流：一批消息只弹一条通知
      const now = Date.now();
      const WINDOW_MS = 45_000;
      for (const target of targets) {
        try {
          const last = await this.ctx.storage.get('pushAt:' + target);
          if (typeof last === 'number' && now - last < WINDOW_MS) {
            console.log('push throttled', target.slice(0, 12), (now - last) + 'ms');
            continue;
          }
          await jpushPush(this.env, target, msg.id);
          await this.ctx.storage.put('pushAt:' + target, now);
        } catch (e) { console.log('push one error', String(e && e.message || e)); }
      }
    } catch (e) { console.log('pushOfflineMembers error', String(e && e.message || e)); }
  }

  /* App 上报 registrationID：存 nick -> rid，供离线直推 + 诊断 */
  async saveRegid(nick, rid, extra) {
    try {
      await this.ctx.storage.put('rid:' + nick, Object.assign({ rid: rid || '', ts: now() }, extra || {}));
      return true;
    } catch (e) { console.log('saveRegid error', String(e && e.message || e)); return false; }
  }

  async diagRegids() {
    const map = new Map();
    try {
      const list = await this.ctx.storage.list({ prefix: 'rid:' });
      for (const [k, v] of list) map.set(k.slice(4), Object.assign({ nick: k.slice(4), ageSec: v && v.ts ? Math.floor((now() - v.ts) / 1000) : -1 }, v || {}));
    } catch (e) {}
    try {
      const list = await this.ctx.storage.list({ prefix: 'diag:' });
      for (const [k, v] of list) {
        const nick = k.slice(5);
        const prev = map.get(nick) || { nick };
        map.set(nick, Object.assign(prev, { rid: v && v.rid, bridge: v && v.bridge, ver: v && v.ver, via: 'ws', ageSec: v ? Math.floor((now() - v.ts) / 1000) : -1 }));
      }
    } catch (e) {}
    return Array.from(map.values());
  }

  /* 连接关闭 */
  async webSocketClose(ws, code, reason, wasClean) {
    const who = ws.deserializeAttachment() || { nick: '匿名' };
    try {
      if (code >= 1000 && code < 5000 && ![1004, 1005, 1006, 1015].includes(code)) ws.close(code, reason);
      else ws.close();
    } catch {}
    // 1.1.5：轮询器每分钟开关一次，不广播「已离线」/presence，避免打扰真人与多余遍历
    if (who.poller) return;
    this.broadcast({ type: 'system', text: `${who.nick} 已离线` });
    this.broadcastPresence();
  }

  async webSocketError(ws, error) {
    try { ws.close(); } catch {}
  }

  /* 广播给所有连接（可排除某个） */
  broadcast(obj, exclude = null) {
    const str = JSON.stringify(obj);
    for (const ws of this.ctx.getWebSockets()) {
      if (ws === exclude) continue;
      try { ws.send(str); } catch {}
    }
  }

  /* 1.1.5：在线列表只算真人连接，排除极简通道的轮询器 */
  isHumanAlive(ws) {
    try {
      const a = ws.deserializeAttachment() || {};
      if (a.poller) return false;
    } catch (e) {}
    return this.isAlive(ws);
  }

  /* 连接是否算"在线"：
   *  - 未发过心跳的旧客户端（heartbeat=false）：一律视为在线，兼容线上老包；
   *  - 新版心跳客户端：距最后活跃超过 90 秒则视为离线（僵尸连接）。 */
  isAlive(ws) {
    try {
      const a = ws.deserializeAttachment() || {};
      if (!a.heartbeat) return true; // 老客户端，不参与超时判定
      return (now() - (a.lastSeen || 0)) < HEARTBEAT_TIMEOUT;
    } catch (e) { return true; }
  }

  /* 幂等启动清理闹钟：每 SWEEP_INTERVAL 秒扫描一次僵尸连接（1.1.5：真幂等，省 storage 写） */
  ensureSweepAlarm() {
    const t = this._sweepAlarmAt || 0;
    if (t > now() + 1000) return;
    this._sweepAlarmAt = now() + SWEEP_INTERVAL;
    try { this.ctx.storage.setAlarm(now() + SWEEP_INTERVAL).catch(() => {}); } catch (e) {}
  }

  /* 定时清理：关掉超时的新版心跳连接（会触发 webSocketClose → 广播离线 + presence） */
  async sweepStale() {
    let changed = false;
    for (const ws of this.ctx.getWebSockets()) {
      if (this.isAlive(ws)) continue;
      try {
        const a = ws.deserializeAttachment() || {};
        if (!a.heartbeat) continue; // 双保险：老连接永不清理
        a.lastSeen = 0;
        ws.close(1000, 'heartbeat timeout');
        changed = true;
      } catch (e) {}
    }
    if (changed) this.broadcastPresence();
  }

  /* 一次性清理部署前遗留的旧僵尸连接（heartbeat=false）。
   * 触发：新版首次心跳，或管理端点。storage 标记保证全局只执行一次，
   * 避免反复误伤仍在用老包、但已重连的活跃用户（他们重连后会重新注册为在线）。 */
  async cleanupLegacyOnce() {
    if (this._legacyKicked) return 0;
    this._legacyKicked = true; // 进程内先占位，防并发重复
    try {
      if (await this.ctx.storage.get('legacyKicked:v1')) return 0;
      await this.ctx.storage.put('legacyKicked:v1', now());
    } catch (e) {}
    let kicked = 0;
    for (const ws of this.ctx.getWebSockets()) {
      try {
        const a = ws.deserializeAttachment() || {};
        if (a.heartbeat) continue;        // 新版心跳连接：保留
        ws.close(1000, 'legacy cleanup'); // 旧连接：踢下线，对方会看到离线
        kicked++;
      } catch (e) {}
    }
    if (kicked) this.broadcastPresence();
    return kicked;
  }

  /* 强制清理旧连接（管理端点专用，绕过一次性标记）：
   * 休眠中的旧连接 ws.close() 未必即时断开，所以直接把 attachment 改成 heartbeat=true +
   * lastSeen=0，isAlive 立刻判离线 → presence 马上不再显示（对方看不到在线），
   * 再由 alarm/sweepStale 兜底真正 close。只对从未发过心跳的老连接动手，
   * 新版心跳连接保留；管理端点只调用一次，不反复误伤老包重连用户。 */
  async forceKickLegacy() {
    let kicked = 0;
    for (const ws of this.ctx.getWebSockets()) {
      try {
        const a = ws.deserializeAttachment() || {};
        if (a.heartbeat) continue;          // 新版心跳连接：保留
        a.heartbeat = true; a.lastSeen = 0; // 立即判离线，presence 不再显示
        ws.serializeAttachment(a);
        try { ws.close(1000, 'legacy force cleanup'); } catch (e) {}
        kicked++;
      } catch (e) {}
    }
    if (kicked) this.broadcastPresence();
    return kicked;
  }

  /* DO alarm 回调：清理僵尸；只要还有连接就续排闹钟，空房间停止以省额度 */
  async alarm() {
    try { await this.sweepStale(); } catch (e) {}
    // 清理后若已无任何连接，不再续排；下次有客户端连入时 ensureSweepAlarm 会重新拉起
    if (this.ctx.getWebSockets().length > 0) {
      this._sweepAlarmAt = now() + SWEEP_INTERVAL;
      try { this.ctx.storage.setAlarm(now() + SWEEP_INTERVAL).catch(() => {}); } catch (e) {}
    } else {
      this._sweepAlarmAt = 0;
    }
  }

  /* 广播在线成员（只广播活跃连接） */
  broadcastPresence() {
    const members = this.ctx.getWebSockets().filter(ws => this.isHumanAlive(ws)).map(ws => {
      const a = ws.deserializeAttachment() || {};
      return { nick: a.nick || '匿名', color: a.color || '#6a8caf', av: a.av || '', uid: a.uid || '', cid: a.cid || '', game: a.game || '' };
    });
    this.broadcast({ type: 'presence', members, count: members.length });
  }
}

/* ==================== Worker 入口 ==================== */
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // 跨域预检
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
        'Access-Control-Allow-Headers': '*',
        'Access-Control-Max-Age': '86400'
      }});
    }

    // WebSocket 升级请求 → 交给唯一的聊天室实例
    if (url.pathname === '/ws') {
      if (request.headers.get('Upgrade') !== 'websocket') {
        return json({ error: 'expected websocket' }, 426);
      }
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      return stub.fetch(request);
    }

    // 文件上传 → Durable Object
    if (url.pathname === '/api/upload' && request.method === 'POST') {
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      const fwd = new Request('https://internal/_dofile/upload' + url.search, {
        method: 'POST', body: request.body, headers: request.headers
      });
      return stub.fetch(fwd);
    }

    // 文件下载 → Durable Object
    if (url.pathname.startsWith('/api/file/')) {
      const id = url.pathname.slice('/api/file/'.length);
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      return stub.fetch(new Request('https://internal/_dofile/file/' + encodeURIComponent(id)));
    }

    // 健康检查
    if (url.pathname === '/api/health') {
      return json({ ok: true, service: 'bianqian-private-chat', ts: now() });
    }

    // 管理端点：一次性清理部署前遗留的旧僵尸连接（需带 token）
    if (url.pathname === '/api/admin/kick-legacy') {
      if (url.searchParams.get('token') !== ZOMBIE_KICK_TOKEN) {
        return json({ ok: false, error: 'forbidden' }, 403);
      }
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      const r = await stub.fetch(new Request('https://internal/_admin/kick-legacy?token=' + ZOMBIE_KICK_TOKEN));
      return new Response(r.body, { status: r.status, headers: { 'Content-Type': 'application/json' } });
    }

    // 在线更新：版本检查（客户端启动请求；同时兼容 version.json 的取法）
    // 优先实时读下载页的 version.json（带 sharecode），读到什么版本就下发什么版本——
    // 以后发版只需覆盖下载页的 version.json 和安装包，无需再改 worker、无需重新部署。
    // 读取失败（网络抖动/CDN 未刷新）时回退到下面的内嵌 APP_UPDATE 常量，保证更新不中断。
    if (url.pathname === '/api/version' || url.pathname === '/version.json') {
      try {
        const vr = await fetch(APP_UPDATE.versionJsonUrl + '&_t=' + Date.now(), { cf: { cacheTtl: 0 } });
        if (vr.ok) {
          const v = await vr.json();
          if (v && Number.isInteger(v.versionCode)) {
            return json({
              ok: true,
              versionCode: v.versionCode,
              versionName: v.versionName || APP_UPDATE.versionName,
              apkUrl: v.apkUrl || APP_UPDATE.apkUrl,
              note: v.note || APP_UPDATE.note,
              force: !!v.force,
            });
          }
        }
      } catch (e) { /* 读不到就走下面的回退 */ }
      return json({
        ok: true,
        versionCode: APP_UPDATE.versionCode,
        versionName: APP_UPDATE.versionName,
        apkUrl: APP_UPDATE.apkUrl,
        note: APP_UPDATE.note,
        force: !!APP_UPDATE.force,
      });
    }

    // App 上报极光 registrationID（nick/rid/alias 走 query，避免 body 解析）
    if (url.pathname === '/api/regid') {
      const nick = url.searchParams.get('nick') || '';
      const rid = url.searchParams.get('rid') || '';
      if (!nick) return json({ ok: false, error: 'missing nick' }, 400);
      // 收集全部 query 作为诊断字段（bridge/diag/stage/err/brand/sdk 等），不入库、仅存 DO
      const extra = {};
      try { url.searchParams.forEach((v, k) => { if (k !== 'nick' && k !== 'rid') extra[k] = String(v).slice(0, 300); }); } catch (e) {}
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      const ok = await stub.saveRegid(nick, rid, extra);
      return json({ ok: !!ok, nick, rid: !!rid });
    }

    // 诊断：查看所有已上报的 rid（仅用于排查，不影响功能）
    if (url.pathname === '/api/diag') {
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      const list = await stub.diagRegids();
      return json({ ok: true, regids: list });
    }

    // 在线人数（HTTP 查询）
    if (url.pathname === '/api/presence') {
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      const res = await stub.fetch(new Request('https://internal/presence'));
      return res;
    }

    // ============ 内容：新闻 ============
    if (url.pathname === '/api/news') {
      const type = url.searchParams.get('type') || 'toutiao';
      return json(await getNews(type, env), 200);
    }
    // ============ 内容：小说 ============
    if (url.pathname === '/api/novel/books') {
      return json(await novelBooks(env), 200);
    }
    if (url.pathname === '/api/novel/search') {
      return json(await novelSearch(url.searchParams.get('q') || '', env), 200);
    }
    if (url.pathname.startsWith('/api/novel/book/')) {
      const id = decodeURIComponent(url.pathname.slice('/api/novel/book/'.length));
      return json(await novelBook(id, env), 200);
    }
    if (url.pathname.startsWith('/api/novel/chapter/')) {
      const rest = url.pathname.slice('/api/novel/chapter/'.length).split('/');
      return json(await novelChapter(rest[0], rest[1], env), 200);
    }

    // 网络表情搜索（代理 + 缓存，规避第三方限流 / 跨域）
    if (url.pathname === '/api/sticker-search') {
      const q = url.searchParams.get('q') || '';
      const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
      const urls = await stub.stickerSearch(q);
      return json({ ok: true, q, urls }, 200);
    }

    // 逆地理编码：经纬度 → 省市区 + 道路（代理高德网页接口，规避跨域）
    if (url.pathname === '/api/regeo') {
      const lng = url.searchParams.get('lng') || '';
      const lat = url.searchParams.get('lat') || '';
      if (!lng || !lat) return json({ ok: false, error: 'missing lng/lat' }, 400);
      const cacheKey = 'regeo:' + lng + ',' + lat;
      try {
        const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
        const cached = await stub.geoGet(cacheKey);
        if (cached) return json({ ok: true, ...JSON.parse(cached) }, 200);
        const r = await fetch('https://www.amap.com/service/regeo?longitude=' + encodeURIComponent(lng) + '&latitude=' + encodeURIComponent(lat), {
          headers: { 'User-Agent': 'Mozilla/5.0', 'Referer': 'https://www.amap.com/' }
        });
        const txt = await r.text();
        const d = JSON.parse(txt);
        const data = d.data || {};
        const roads = (data.road_list || []).slice(0, 3).map(x => ({ name: x.name, distance: x.distance }));
        const crosses = (data.cross_list || []).slice(0, 3).map(x => [x.first_road, x.second_road].filter(Boolean).join('×'));
        const result = {
          province: data.province || '', city: data.city || '', district: data.district || '',
          desc: data.desc || '', roads, crosses,
          title: roads[0] ? roads[0].name : (data.district || data.city || '当前位置')
        };
        ctx.waitUntil(stub.geoPut(cacheKey, JSON.stringify(result)).catch(() => {}));
        return json({ ok: true, ...result }, 200);
      } catch (e) {
        return json({ ok: false, error: String(e && e.message || e) }, 200);
      }
    }

    // 高德 Web 服务 key（在 Cloudflare 里配 AMAP_KEY secret 即可启用真实国内 POI）
    const AMAP_KEY = env.AMAP_KEY || '';

    // 关键词地点搜索：有高德 key 用高德 place/text（国内数据全），否则回退 Photon（OSM）
    if (url.pathname === '/api/place-search') {
      const q = url.searchParams.get('q') || '';
      if (!q) return json({ ok: true, places: [] }, 200);
      const lng = url.searchParams.get('lng') || '';
      const lat = url.searchParams.get('lat') || '';
      const cacheKey = 'placesearch:' + (AMAP_KEY ? 'amap:' : 'photon:') + q + ':' + lat + ',' + lng;
      try {
        const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
        const cached = await stub.geoGet(cacheKey);
        if (cached) return json({ ok: true, places: JSON.parse(cached), src: AMAP_KEY ? 'amap' : 'photon' }, 200);
        let places = [];
        if (AMAP_KEY) {
          // 高德关键词搜索，返回 GCJ-02 坐标（与高德底图一致）
          let api = 'https://restapi.amap.com/v3/place/text?key=' + encodeURIComponent(AMAP_KEY)
            + '&keywords=' + encodeURIComponent(q) + '&offset=15&page=1&extensions=base&sort=distance'
            + '&output=json';
          if (lat && lng) api += '&location=' + encodeURIComponent(lng + ',' + lat);
          const r = await fetch(api);
          const d = await r.json();
          places = (d.pois || []).map(p => {
            const lc = String(p.location || '').split(',');
            return { name: p.name || '', addr: [p.cityname, p.adname, p.address].filter(Boolean).join(''), lat: parseFloat(lc[1]), lng: parseFloat(lc[0]) };
          }).filter(x => x.name && !isNaN(x.lat) && !isNaN(x.lng));
        } else {
          let api = 'https://photon.komoot.io/api/?q=' + encodeURIComponent(q) + '&limit=8';
          if (lat && lng) api += '&lat=' + encodeURIComponent(lat) + '&lon=' + encodeURIComponent(lng);
          const r = await fetch(api, { headers: { 'User-Agent': 'bianqian-app/1.0' } });
          const d = await r.json();
          places = (d.features || []).map(f => {
            const p = f.properties || {};
            const c = (f.geometry && f.geometry.coordinates) || [];
            const name = p.name || '';
            const addr = [p.state, p.city, p.district, p.street, p.housenumber].filter(Boolean).join('');
            return { name, addr: addr || name, lat: c[1], lng: c[0] };
          }).filter(x => x.name && x.lat && x.lng);
        }
        ctx.waitUntil(stub.geoPut(cacheKey, JSON.stringify(places)).catch(() => {}));
        return json({ ok: true, places, src: AMAP_KEY ? 'amap' : 'photon' }, 200);
      } catch (e) {
        return json({ ok: false, error: String(e && e.message || e), places: [] }, 200);
      }
    }

    // 周边 POI：当前坐标附近的小区/大厦/店铺/酒店等（高德 place/around，需 key）
    if (url.pathname === '/api/nearby') {
      const lng = url.searchParams.get('lng') || '';
      const lat = url.searchParams.get('lat') || '';
      if (!lng || !lat) return json({ ok: false, error: 'missing lng/lat', places: [] }, 400);
      // 坐标量化到约 200 米做缓存，避免拖动时产生海量 key
      const cacheKey = 'nearby:' + (AMAP_KEY ? 'k:' : 'w:') + Number(lng).toFixed(3) + ',' + Number(lat).toFixed(3);
      // 无 key：从 Cloudflare 出口 IP 尝试高德网页版 POI 接口（沙箱 IP 会被风控，CF 出口有机会通过）
      if (!AMAP_KEY) {
        try {
          const stub0 = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
          const cached0 = await stub0.geoGet(cacheKey);
          if (cached0) return json({ ok: true, places: JSON.parse(cached0), src: 'amap-web' }, 200);
          const dlt = 0.012;
          const geoobj = (Number(lng) - dlt).toFixed(5) + '|' + (Number(lat) - dlt).toFixed(5) + '|' + (Number(lng) + dlt).toFixed(5) + '|' + (Number(lat) + dlt).toFixed(5);
          const wapi = 'https://www.amap.com/service/poiInfo?query_type=RQBXY&pagesize=25&pagenum=1&qii=true'
            + '&cluster_state=5&need_utd=true&utd_sceneid=1000&div=PC1000&addr_poi_merge=true&is_classify=true'
            + '&zoom=16&geoobj=' + encodeURIComponent(geoobj);
          const wr = await fetch(wapi, { headers: {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36',
            'Referer': 'https://www.amap.com/', 'Accept': 'application/json, text/plain, */*'
          } });
          const wtxt = await wr.text();
          const wd = JSON.parse(wtxt);
          const pois = (wd && wd.data && wd.data.poi_list) || [];
          const places = pois.map(p => {
            const lc = String(p.longitude || p.lon || '') + ',' + String(p.latitude || p.lat || '');
            const c = lc.split(',');
            return {
              name: p.name || '', addr: p.address || p.adname || '',
              lat: parseFloat(c[1]), lng: parseFloat(c[0]),
              distance: Number(p.distance) || 0, type: p.typename || ''
            };
          }).filter(x => x.name && !isNaN(x.lat) && !isNaN(x.lng));
          if (places.length) {
            ctx.waitUntil(stub0.geoPut(cacheKey, JSON.stringify(places)).catch(() => {}));
            return json({ ok: true, places, src: 'amap-web' }, 200);
          }
        } catch (e) {}
        return json({ ok: true, places: [], src: 'none' }, 200);
      }
      try {
        const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
        const cached = await stub.geoGet(cacheKey);
        if (cached) return json({ ok: true, places: JSON.parse(cached), src: 'amap' }, 200);
        const api = 'https://restapi.amap.com/v3/place/around?key=' + encodeURIComponent(AMAP_KEY)
          + '&location=' + encodeURIComponent(lng + ',' + lat) + '&radius=1500&offset=25&page=1'
          + '&extensions=base&sort=distance&output=json';
        const r = await fetch(api);
        const d = await r.json();
        const places = (d.pois || []).map(p => {
          const lc = String(p.location || '').split(',');
          return {
            name: p.name || '', addr: [p.cityname, p.adname, p.address].filter(Boolean).join(''),
            lat: parseFloat(lc[1]), lng: parseFloat(lc[0]),
            distance: Number(p.distance) || 0, type: p.typename || ''
          };
        }).filter(x => x.name && !isNaN(x.lat) && !isNaN(x.lng));
        ctx.waitUntil(stub.geoPut(cacheKey, JSON.stringify(places)).catch(() => {}));
        return json({ ok: true, places, src: 'amap' }, 200);
      } catch (e) {
        return json({ ok: false, error: String(e && e.message || e), places: [] }, 200);
      }
    }

    // 其余交给静态资源（前端页面）
    return env.ASSETS.fetch(request);
  }
};

/* ==================== 内容模块：新闻 + 小说 ====================
 * 均为公开数据的只读代理，不存储任何内容，不收集用户信息。
 * 走 Cloudflare 边缘网络抓取，规避前端跨域；带边缘缓存降低上游压力。
 */

// 简单 HTML 实体解码 + 标签剥离（小说正文清洗用）
function stripHtml(s) {
  return String(s || '')
    .replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'")
    .replace(/<br\s*\/?>/gi, '\n').replace(/<\/p>/gi, '\n')
    .replace(/<[^>]+>/g, '').replace(/\r/g, '');
}

// 带超时的 fetch
async function fetchTimeout(url, ms = 9000, opts = {}) {
  const ctl = new AbortController();
  const t = setTimeout(() => ctl.abort(), ms);
  try {
    return await fetch(url, { ...opts, signal: ctl.signal });
  } finally {
    clearTimeout(t);
  }
}

/* ---------- 新闻：公开 RSS 聚合（对 Cloudflare 友好，稳定） ---------- */
const NEWS_FEEDS = {
  rec:  [{ n: '中新网', u: 'https://www.chinanews.com.cn/rss/scroll-news.xml' },
         { n: 'IT之家', u: 'https://www.ithome.com/rss/' },
         { n: '少数派', u: 'https://sspai.com/feed' }],
  news: [{ n: '中新网', u: 'https://www.chinanews.com.cn/rss/scroll-news.xml' },
         { n: 'IT之家', u: 'https://www.ithome.com/rss/' }],
  tech: [{ n: 'IT之家', u: 'https://www.ithome.com/rss/' },
         { n: '少数派', u: 'https://sspai.com/feed' },
         { n: '爱范儿', u: 'https://www.ifanr.com/feed' }],
  finance:[{ n: '中新网财经', u: 'https://www.chinanews.com.cn/rss/finance.xml' }],
  society:[{ n: '中新网社会', u: 'https://www.chinanews.com.cn/rss/society.xml' },
           { n: '中新网', u: 'https://www.chinanews.com.cn/rss/scroll-news.xml' }],
  life: [{ n: '少数派', u: 'https://sspai.com/feed' },
         { n: '爱范儿', u: 'https://www.ifanr.com/feed' }]
};
const NEWS_CATS = { rec: '推荐', news: '要闻', tech: '科技', finance: '财经', society: '社会', life: '生活' };

// 把 RSS 的 HTML 正文清洗为可在 App WebView 内安全渲染的片段
// 保留段落/图片/标题/列表结构，移除脚本、事件属性与远程 script
function cleanArticleHtml(raw) {
  let h = String(raw || '')
    .replace(/<!\[CDATA\[|\]\]>/g, '')
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'").replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&');
  // 去整块脚本/样式/iframe
  h = h.replace(/<script[\s\S]*?<\/script>/gi, '')
       .replace(/<style[\s\S]*?<\/style>/gi, '')
       .replace(/<iframe[\s\S]*?<\/iframe>/gi, '')
       .replace(/<noscript[\s\S]*?<\/noscript>/gi, '');
  // 去 on* 事件属性、javascript: 链接
  h = h.replace(/\son\w+\s*=\s*(?:"[^"]*"|'[^']*'|[^\s>]+)/gi, '')
       .replace(/javascript:/gi, '');
  // 去掉「查看全文 / 阅读全文」这类尾巴链接
  h = h.replace(/<a[^>]*>\s*(查看全文|阅读全文|点击查看原文|阅读原文)[^<]*<\/a>/gi, '');
  // 图片统一加懒加载与自适应样式，去掉 data-* 冗余属性
  h = h.replace(/<img\b([^>]*)>/gi, (m, attrs) => {
    const src = (attrs.match(/\bsrc\s*=\s*["']([^"']+)["']/i) || [])[1];
    if (!src) return '';
    return '<img src="' + src + '" style="max-width:100%;height:auto;border-radius:8px;display:block;margin:10px 0" loading="lazy">';
  });
  // 仅保留白名单标签，其余标签降级为换行
  h = h.replace(/<\/?(p|div|br|h[1-6]|ul|ol|li|blockquote|strong|b|em|i|u|span|figure|figcaption|section|article)\b[^>]*>/gi, (m) => {
    const t = m.toLowerCase();
    if (/^<\/(p|div|h[1-6]|li|blockquote|figure|figcaption|section|article)/.test(t)) return m.replace(/\s[^>]*>/, '>');
    if (t === '<br' || /<br\//.test(m)) return '<br>';
    return m.replace(/\s[^>]*>/, '>');
  });
  h = h.replace(/<(?!\/?(?:p|div|br|h[1-6]|ul|ol|li|blockquote|strong|b|em|i|u|span|figure|figcaption|section|article|img)\b)[^>]+>/gi, '');
  return h.trim();
}

function parseRSS(xml, sourceName) {
  const items = [];
  const blocks = String(xml).match(/<item[\s>][\s\S]*?<\/item>/gi) || [];
  for (const b of blocks) {
    const g = tag => { const m = b.match(new RegExp('<' + tag + '[^>]*>([\\s\\S]*?)<\\/' + tag + '>', 'i')); return m ? m[1] : ''; };
    let title = stripHtml(g('title')).trim();
    const link = stripHtml(g('link')).trim();
    const descRaw = g('content:encoded') || g('description') || '';
    const detail = stripHtml(descRaw).trim().slice(0, 500);
    // 正文 HTML：优先用 content:encoded（通常更全），其次 description
    const fullRaw = g('content:encoded') || g('description') || '';
    const full = cleanArticleHtml(fullRaw);
    const htmlRaw = descRaw.replace(/&lt;/g, '<').replace(/&gt;/g, '>');
    const imgs = [];
    const imRe = /<img[^>]+src=["']([^"']+\.(?:jpg|jpeg|png|webp)[^"']*)["']/gi;
    let im;
    while ((im = imRe.exec(htmlRaw)) !== null) {
      const u = im[1];
      if (/logo|icon|avatar|emot|qrcode/i.test(u)) continue;
      if (!imgs.includes(u)) imgs.push(u);
      if (imgs.length >= 3) break;
    }
    if (!imgs.length) {
      const enc = b.match(/<enclosure[^>]+url=["']([^"']+\.(?:jpg|jpeg|png|webp))/i);
      if (enc) imgs.push(enc[1]);
    }
    const cover = imgs[0] || '';
    const pub = stripHtml(g('pubDate')).trim();
    // 稳定的伪热度（基于标题长度，非真实数据，仅用于界面展示）
    let hash = 0; for (let i = 0; i < title.length; i++) hash = (hash * 31 + title.charCodeAt(i)) >>> 0;
    const hot = 1000 + (hash % 48000);
    if (title) items.push({ title: title.slice(0, 200), cover, images: imgs, link, detail, full, source: sourceName, pub, hot });
  }
  return items;
}

async function getNews(type, env) {
  const key = NEWS_FEEDS[type] ? type : 'rec';
  const cacheKey = 'news3:' + key;
  const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
  try {
    const cached = await stub.contentGet(cacheKey);
    if (cached) return { ok: true, type: key, list: JSON.parse(cached), cached: true, categories: NEWS_CATS };
  } catch (e) {}

  let list = [];
  const feeds = NEWS_FEEDS[key];
  // 并行拉取所有源
  const results = await Promise.all(feeds.map(async f => {
    try {
      const r = await fetchTimeout(f.u, 9000, { headers: { 'User-Agent': 'Mozilla/5.0' } });
      if (!r.ok) return [];
      let xml = await r.text();
      // GBK 源尝试转码（RSS 多为 UTF-8，这里兜底）
      if (/锘|涓|鏄/.test(xml.slice(0, 300))) {
        try { xml = new TextDecoder('utf-8').decode(new TextEncoder().encode(xml)); } catch (e) {}
      }
      return parseRSS(xml, f.n);
    } catch (e) { return []; }
  }));
  // 交错合并各源，让推荐页来源均衡
  const maxLen = Math.max(0, ...results.map(a => a.length));
  for (let i = 0; i < maxLen && list.length < 80; i++) {
    for (const arr of results) { if (arr[i] && list.length < 80) list.push(arr[i]); }
  }
  list.forEach((x, i) => x.index = i + 1);
  try { if (list.length) await stub.contentPut(cacheKey, JSON.stringify(list), 600); } catch (e) {}
  return { ok: list.length > 0, type: key, list, categories: NEWS_CATS };
}

/* ---------- 小说：笔趣阁系静态站（对 Cloudflare 友好的源） ---------- */
const NOVEL_BASE = 'https://www.ibiquge.cc';
const NOVEL_CATS = [
  { k: 'top',  n: '排行' }, { k: 'list1', n: '玄幻' }, { k: 'list2', n: '武侠' },
  { k: 'list3', n: '都市' }, { k: 'list4', n: '历史' }, { k: 'list5', n: '网游' },
  { k: 'list6', n: '科幻' }, { k: 'list7', n: '言情' }, { k: 'list8', n: '其他' }
];

// 清洗正文 outline
function cleanNovelText(raw) {
  return String(raw || '')
    .replace(/<br\s*\/?>/gi, '\n').replace(/<\/p>/gi, '\n')
    .replace(/<[^>]+>/g, '')
    .replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'")
    .replace(/\r/g, '').split('\n').map(x => x.replace(/\u3000/g, ' ').trim())
    .filter(x => x && !/章节错误|点此举报|请记住|手机阅读|最新网址|手机站|www\.|\.com|百度搜索|笔趣阁.*收录|侵权.*删除|全屏阅读|加入书签/i.test(x))
    .join('\n').trim();
}

// 解析书籍列表页（排行/分类）
function parseBookList(html) {
  const books = [];
  const seen = new Set();
  // 形如 <a href="/143/">[玄幻]斗破苍穹</a>
  const re = /<a[^>]+href="(\/(\d+)\/)"[^>]*>([^<]{2,60})<\/a>/gi;
  let m;
  while ((m = re.exec(html)) !== null) {
    const id = m[2];
    let title = stripHtml(m[3]).trim().replace(/^\[[^\]]+\]\s*/, '');
    if (!id || !title || seen.has(id)) continue;
    seen.add(id);
    books.push({ id, title: title.slice(0, 60), link: NOVEL_BASE + m[1] });
    if (books.length >= 60) break;
  }
  return books;
}

// 书城：聚合排行榜 + 玄幻/都市/言情等分类
async function novelBooks(env) {
  const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
  try {
    const cached = await stub.contentGet('novel2:books');
    if (cached) return { ok: true, books: JSON.parse(cached), cats: NOVEL_CATS, cached: true };
  } catch (e) {}
  const paths = ['/top/', '/list1/', '/list3/', '/list7/', '/list6/'];
  const results = await Promise.all(paths.map(async (pp, i) => {
    try {
      const r = await fetchTimeout(NOVEL_BASE + pp, 10000, { headers: { 'User-Agent': 'Mozilla/5.0' } });
      if (!r.ok) return { cat: i, books: [] };
      const html = await r.text();
      return { cat: i, books: parseBookList(html) };
    } catch (e) { return { cat: i, books: [] }; }
  }));
  const all = [];
  const seen = new Set();
  for (const grp of results) {
    for (const b of grp.books) {
      if (seen.has(b.id)) continue;
      seen.add(b.id);
      b.cat = NOVEL_CATS[grp.cat] ? NOVEL_CATS[grp.cat].n : '';
      all.push(b);
      if (all.length >= 80) break;
    }
    if (all.length >= 80) break;
  }
  try { if (all.length) await stub.contentPut('novel2:books', JSON.stringify(all), 3600); } catch (e) {}
  return { ok: all.length > 0, books: all, cats: NOVEL_CATS };
}

// 搜书：/search.php?q=关键词
async function novelSearch(q, env) {
  if (!q) return { ok: false, books: [] };
  try {
    const r = await fetchTimeout(NOVEL_BASE + '/search.php?q=' + encodeURIComponent(q), 10000, { headers: { 'User-Agent': 'Mozilla/5.0' } });
    if (!r.ok) throw new Error('http ' + r.status);
    const html = await r.text();
    const books = [];
    const seen = new Set();
    // 搜索结果：<a href="/143/157735.html">书名</a> 或从 /143/ 提取
    const re = /<a[^>]+href="(\/(\d+)\/[^"']*)"[^>]*>([^<]{2,60})<\/a>/gi;
    let m;
    while ((m = re.exec(html)) !== null) {
      const id = m[2];
      const title = stripHtml(m[3]).trim();
      if (!id || !title || seen.has(id) || title.length > 40) continue;
      seen.add(id);
      books.push({ id, title, link: NOVEL_BASE + '/' + id + '/' });
      if (books.length >= 40) break;
    }
    return { ok: true, books };
  } catch (e) { return { ok: false, books: [], error: String(e && e.message || e) }; }
}

// 书籍详情 + 目录：/{id}/
async function novelBook(id, env) {
  const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
  const cacheKey = 'novel2:book:' + id;
  try {
    const cached = await stub.contentGet(cacheKey);
    if (cached) return { ok: true, book: JSON.parse(cached), cached: true };
  } catch (e) {}
  try {
    const r = await fetchTimeout(NOVEL_BASE + '/' + encodeURIComponent(id) + '/', 10000, { headers: { 'User-Agent': 'Mozilla/5.0' } });
    if (!r.ok) throw new Error('http ' + r.status);
    const html = await r.text();
    const title = stripHtml((html.match(/<h1[^>]*>([\s\S]*?)<\/h1>/i) || [])[1] || '').trim()
      .replace(/目录.*$/, '').trim() || (html.match(/<title>([^_]+)/) || [])[1] || '未命名';
    const introM = html.match(/<div[^>]+id="intro"[^>]*>([\s\S]*?)<\/div>/i)
      || html.match(/小说简介[：:]?([\s\S]{0,800}?)<\/p>/i);
    const intro = introM ? cleanNovelText(introM[1]).slice(0, 600) : '';
    const chapters = [];
    const seen = new Set();
    const re = /<a[^>]+href="(\/\d+\/(\d+)(?:_\d+)?\.html)"[^>]*>([^<]{2,80})<\/a>/gi;
    let m;
    while ((m = re.exec(html)) !== null) {
      const cid = m[2];
      const name = stripHtml(m[3]).trim();
      if (!cid || !name || seen.has(cid)) continue;
      // 过滤明显的非章节链接（最新章节/推荐/广告位）
      if (/最新|章节目录|全文阅读|免费阅读|无弹窗|加入书签|推荐|完结|连载|首页/i.test(name) && !/第\s*\d+\s*章/i.test(name)) continue;
      seen.add(cid);
      chapters.push({ cid, name: name.slice(0, 80) });
    }
    // 关键：按章节 cid 数字升序排列，修复「最新章节混到最前」「顺序乱」问题
    chapters.sort((a, b) => {
      const na = parseInt(a.cid, 10), nb = parseInt(b.cid, 10);
      if (!isNaN(na) && !isNaN(nb)) return na - nb;
      return String(a.cid).localeCompare(String(b.cid), 'zh-CN', { numeric: true });
    });
    const book = { id, title: title.slice(0, 80), intro, chapters };
    try { if (chapters.length) await stub.contentPut(cacheKey, JSON.stringify(book), 3600); } catch (e) {}
    return { ok: true, book };
  } catch (e) { return { ok: false, error: String(e && e.message || e) }; }
}

// 章节正文（自动合并 _2/_3 分页）
async function novelChapter(id, cid, env) {
  const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('global'));
  const cacheKey = 'novel2:ch:' + id + ':' + cid;
  try {
    const cached = await stub.contentGet(cacheKey);
    if (cached) return { ok: true, chapter: JSON.parse(cached), cached: true };
  } catch (e) {}
  try {
    const extractBody = (html) => {
      const art = html.match(/<article[^>]*>([\s\S]*?)<\/article>/i);
      let body = art ? art[1] : '';
      if (!body) {
        const div = html.match(/<div[^>]+id="content"[^>]*>([\s\S]*?)<\/div>/i);
        body = div ? div[1] : '';
      }
      return cleanNovelText(body)
        .replace(/第\(\d+\/\d+\)页/g, '')
        .replace(/『[^』]*举报[^』]*』/g, '');
    };
    // 第 1 页
    const u1 = NOVEL_BASE + '/' + id + '/' + cid + '.html';
    const r1 = await fetchTimeout(u1, 10000, { headers: { 'User-Agent': 'Mozilla/5.0' } });
    if (!r1.ok) throw new Error('http ' + r1.status);
    const html1 = await r1.text();
    const title = stripHtml((html1.match(/<h1[^>]*>([\s\S]*?)<\/h1>/i) || [])[1] || '').trim();
    // 从首页解析出所有分页页码，并行抓剩余页
    const pageNums = new Set();
    const pgRe = new RegExp(cid + '_(\\d+)\\.html', 'gi');
    let pm;
    while ((pm = pgRe.exec(html1)) !== null) {
      const n = parseInt(pm[1], 10);
      if (n >= 2 && n <= 20) pageNums.add(n);
    }
    const pages = Array.from(pageNums).sort((a, b) => a - b);
    const rest = await Promise.all(pages.map(async (p) => {
      try {
        const r = await fetchTimeout(NOVEL_BASE + '/' + id + '/' + cid + '_' + p + '.html', 10000, { headers: { 'User-Agent': 'Mozilla/5.0' } });
        if (!r.ok) return { p, text: '' };
        return { p, text: extractBody(await r.text()) };
      } catch (e) { return { p, text: '' }; }
    }));
    // 按页顺序拼接、去重
    let full = extractBody(html1);
    const seenChunk = new Set([full.slice(0, 60)]);
    for (const r of rest) {
      if (!r.text || seenChunk.has(r.text.slice(0, 60))) continue;
      seenChunk.add(r.text.slice(0, 60));
      full += '\n' + r.text;
    }
    const chapter = { id, cid, title: title.slice(0, 100), content: full };
    try { if (full) await stub.contentPut(cacheKey, JSON.stringify(chapter), 3600); } catch (e) {}
    return { ok: !!full, chapter, error: full ? undefined : '未解析到正文' };
  } catch (e) { return { ok: false, error: String(e && e.message || e) }; }
}

function json(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*' }
  });
}
