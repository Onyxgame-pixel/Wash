"use strict";
/*
 * Сервер для Telegram Mini App «Мойка & Биржа».
 * Без зависимостей, нужен только Node.js 18+.
 *
 * Переменные окружения:
 *   BOT_TOKEN   токен бота из BotFather (обязательно)
 *   ADMIN_IDS   Telegram ID администраторов через запятую (видят статистику в игре)
 *   ADMIN_KEY   необязательно: секретный ключ для просмотра статистики в браузере
 *   PORT        порт (по умолчанию 3000)
 *   WEBAPP_URL  адрес игры для кнопки «Играть» (по умолчанию адрес этого сервера)
 *   PUBLIC_URL  публичный адрес сервера (на Render берётся автоматически)
 *   DATA_FILE   путь к файлу с данными (по умолчанию ./data.json), если не задан Upstash
 *   UPSTASH_REDIS_REST_URL, UPSTASH_REDIS_REST_TOKEN  внешняя бесплатная база (Upstash Redis).
 *               Нужна на хостингах с временным диском (бесплатный Render): без неё игроки пропадают при перезапуске.
 */
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = Number(process.env.PORT) || 3000;
const BOT_TOKEN = process.env.BOT_TOKEN || "";
const ADMIN_IDS = new Set((process.env.ADMIN_IDS || "").split(",").map(s => s.trim()).filter(Boolean));
const ADMIN_KEY = process.env.ADMIN_KEY || "";
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, "data.json");
const UP_URL = process.env.UPSTASH_REDIS_REST_URL || "";
const UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || "";
const MAX_BODY = 512 * 1024;
const TG_API = process.env.TG_API || "https://api.telegram.org";
const PUBLIC_URL = (process.env.PUBLIC_URL || process.env.RENDER_EXTERNAL_URL || "").replace(/\/$/, "");
const WEBAPP_URL = (process.env.WEBAPP_URL || PUBLIC_URL).trim();
const WH_SECRET = crypto.createHash("sha256").update("wh:" + (process.env.BOT_TOKEN || "")).digest("hex").slice(0, 48);
const AUTH_MAX_AGE_SEC = 7 * 24 * 3600;

if (!BOT_TOKEN) console.warn("⚠ BOT_TOKEN не задан — все запросы к /api будут отклонены.");

/* ---------- хранилище ---------- */
const REMOTE = !!(UP_URL && UP_TOKEN);
const FLUSH_MS = Number(process.env.FLUSH_MS) || 45000;
let db = { users: {} };
const dirty = new Set();
let fileDirty = false, writing = false, flushing = false, urgentTimer = null;

// в базу попадает компактный профиль (без большого сохранения игры)
const profileOf = u => ({ id: u.id, created: u.created, seen: u.seen, name: u.name, stats: u.stats, ref: u.ref, played: !!u.played });

async function up(cmds) {
  const r = await fetch(UP_URL.replace(/\/$/, "") + "/pipeline", {
    method: "POST",
    headers: { Authorization: "Bearer " + UP_TOKEN, "Content-Type": "application/json" },
    body: JSON.stringify(cmds)
  });
  if (!r.ok) throw new Error("upstash HTTP " + r.status);
  const j = await r.json();
  for (const x of j) if (x && x.error) throw new Error("upstash: " + x.error);
  return j.map(x => x.result);
}
async function loadRemote() {
  let cursor = "0", n = 0;
  do {
    const [res] = await up([["HSCAN", "users", cursor, "COUNT", 200]]);
    cursor = String(res[0]);
    const flat = res[1] || [];
    for (let i = 0; i < flat.length; i += 2) {
      try { const p = JSON.parse(flat[i + 1]); db.users[p.id] = { ...p, state: null }; n++; } catch (e) { /* битая запись */ }
    }
  } while (cursor !== "0");
  console.log("Игроков загружено из Upstash:", n);
}
function loadFile() {
  try {
    db = JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
    if (!db || typeof db.users !== "object") db = { users: {} };
  } catch (e) { /* первый запуск */ }
}
async function loadAll() {
  if (REMOTE) {
    for (let i = 1; ; i++) {
      try { await loadRemote(); break; }
      catch (e) {
        console.error("Upstash (загрузка):", e.message);
        if (i >= 4) process.exit(1);   // без загрузки стартовать нельзя: можно затереть старые данные
        await new Promise(r => setTimeout(r, 2000 * i));
      }
    }
  } else loadFile();
  for (const u of Object.values(db.users)) {
    if (u.played === undefined) u.played = !!u.state;
    if (!u.ref) u.ref = { by: null, count: 0, pending: 0, welcome: false, friends: [] };
    if (!u.stats) u.stats = { worlds: 0, cars: 0, earned: 0, world: 1 };
  }
}

function markDirty(id, urgent) {
  if (REMOTE) {
    if (id) dirty.add(String(id));
    if (urgent && !urgentTimer) urgentTimer = setTimeout(() => { urgentTimer = null; flushRemote(); }, 1500);
  } else fileDirty = true;
}
async function flushRemote() {
  if (!REMOTE || flushing) return;
  flushing = true;
  try {
    while (dirty.size) {
      const ids = [...dirty].slice(0, 100); ids.forEach(i => dirty.delete(i));
      try { await up(ids.map(id => ["HSET", "users", id, JSON.stringify(profileOf(db.users[id]))])); }
      catch (e) { ids.forEach(i => dirty.add(i)); console.error("Upstash (сохранение):", e.message); break; }
    }
  } finally { flushing = false; }
}
function flushFile(sync) {
  if (!fileDirty || writing) return;
  fileDirty = false;
  const tmp = DATA_FILE + ".tmp", body = JSON.stringify(db);
  if (sync) { fs.writeFileSync(tmp, body); fs.renameSync(tmp, DATA_FILE); return; }
  writing = true;
  fs.writeFile(tmp, body, err => {
    if (err) { writing = false; fileDirty = true; return console.error("save:", err.message); }
    fs.rename(tmp, DATA_FILE, e => { writing = false; if (e) { fileDirty = true; console.error("save:", e.message); } });
  });
}
setInterval(() => { if (REMOTE) flushRemote(); else flushFile(false); }, REMOTE ? FLUSH_MS : 3000);
for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, async () => {
  try {
    if (REMOTE) await Promise.race([flushRemote(), new Promise(r => setTimeout(r, 4000))]);
    else { fileDirty = true; flushFile(true); }
  } catch (e) { /* ничего */ }
  process.exit(0);
});

/* ---------- проверка подписи Telegram initData ---------- */
function verifyInitData(raw) {
  if (!raw || !BOT_TOKEN || typeof raw !== "string") return null;
  try {
    const p = new URLSearchParams(raw);
    const hash = p.get("hash");
    if (!hash || hash.length !== 64) return null;
    p.delete("hash");
    const str = [...p.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([k, v]) => k + "=" + v).join("\n");
    const secret = crypto.createHmac("sha256", "WebAppData").update(BOT_TOKEN).digest();
    const calc = crypto.createHmac("sha256", secret).update(str).digest("hex");
    if (!crypto.timingSafeEqual(Buffer.from(calc), Buffer.from(hash))) return null;
    const age = Date.now() / 1000 - Number(p.get("auth_date") || 0);
    if (!(age >= -60 && age <= AUTH_MAX_AGE_SEC)) return null;
    const user = JSON.parse(p.get("user") || "null");
    if (!user || !user.id) return null;
    return { user, start_param: p.get("start_param") || "" };
  } catch (e) { return null; }
}

/* ---------- пользователи ---------- */
const displayName = u => String(u.first_name || u.username || "Игрок").slice(0, 24);

function touch(auth) {
  const id = String(auth.user.id), now = Date.now();
  let u = db.users[id], isNew = false;
  if (!u) {
    isNew = true;
    u = db.users[id] = {
      id, created: now, seen: now, name: "", state: null, played: false,
      stats: { worlds: 0, cars: 0, earned: 0, world: 1 },
      ref: { by: null, count: 0, pending: 0, welcome: false, friends: [] }
    };
    // реферал: только для совсем нового игрока, ссылка берётся из подписанных данных Telegram
    const m = /^ref_(\d{1,15})$/.exec(auth.start_param || "");
    if (m && m[1] !== id && db.users[m[1]]) {
      const r = db.users[m[1]];
      u.ref.by = m[1]; u.ref.welcome = true;
      r.ref.count++; r.ref.pending++;
      r.ref.friends.push({ name: displayName(auth.user), at: now });
      if (r.ref.friends.length > 200) r.ref.friends.shift();
      markDirty(m[1], true);
    }
  }
  u.name = displayName(auth.user);
  u.seen = now;
  markDirty(id, isNew);
  return u;
}

const isAdmin = id => ADMIN_IDS.has(String(id));
const refInfo = u => ({
  count: u.ref.count, pending: u.ref.pending, welcome: !!u.ref.welcome,
  friends: u.ref.friends.slice(-10).map(f => f.name)
});

function computeStats(st) {
  let worlds = 0, earned = 0, unlocked = 0;
  const w = st && st.worlds && typeof st.worlds === "object" ? st.worlds : {};
  for (const k of Object.keys(w).slice(0, 40)) {
    const s = w[k];
    if (!s || typeof s !== "object") continue;
    if (s.unlocked) unlocked++;
    if (Array.isArray(s.goalsDone) && s.goalsDone.length > 0 && s.goalsDone.every(x => x === true)) worlds++;
    const e = Number(s.earned);
    if (isFinite(e) && e > 0) earned += Math.min(e, 1e15);
  }
  const cars = st && st.collection && typeof st.collection === "object" ? Math.min(Object.keys(st.collection).length, 300) : 0;
  return { worlds: Math.min(worlds, 20), cars, earned, world: Math.max(1, Math.min(unlocked, 20)) };
}

/* ---------- рейтинг ---------- */
let lb = { t: 0, list: [] };
function board() {
  if (Date.now() - lb.t < 5000) return lb.list;
  const list = Object.values(db.users).filter(u => u.played).map(u => ({ id: u.id, name: u.name || "Игрок", ...u.stats }));
  list.sort((a, b) => b.worlds - a.worlds || b.cars - a.cars || b.earned - a.earned);
  list.forEach((x, i) => { x.rank = i + 1; });
  lb = { t: Date.now(), list };
  return list;
}
const pub = (p, meId) => ({ rank: p.rank, name: p.name, worlds: p.worlds, world: p.world, cars: p.cars, earned: p.earned, me: p.id === meId });

/* ---------- статистика для владельца ---------- */
function adminStats() {
  const now = Date.now(), us = Object.values(db.users);
  const c = f => us.filter(f).length;
  return {
    total: us.length,
    online: c(u => now - u.seen < 120e3),
    day: c(u => now - u.seen < 864e5),
    week: c(u => now - u.seen < 6048e5),
    new24: c(u => now - u.created < 864e5),
    new7: c(u => now - u.created < 6048e5),
    invited: c(u => u.ref.by),
    played: c(u => u.played),
    time: now
  };
}
function keyOk(k) {
  if (!ADMIN_KEY || typeof k !== "string") return false;
  const a = Buffer.from(k), b = Buffer.from(ADMIN_KEY);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

/* ---------- Telegram-бот: ответ на /start ---------- */
async function tg(method, body) {
  try {
    const r = await fetch(TG_API + "/bot" + BOT_TOKEN + "/" + method, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
    const j = await r.json();
    if (!j.ok) console.error("Telegram " + method + ":", j.description);
    return j;
  } catch (e) { console.error("Telegram " + method + ":", e.message); return null; }
}
async function setupBot() {
  if (!BOT_TOKEN || !PUBLIC_URL) { console.warn("Бот: не задан PUBLIC_URL — ответ на /start отключён"); return; }
  await tg("setWebhook", { url: PUBLIC_URL + "/tg", secret_token: WH_SECRET, allowed_updates: ["message"] });
  await tg("setMyCommands", { commands: [{ command: "start", description: "Начать игру" }] });
  if (WEBAPP_URL) await tg("setChatMenuButton", { menu_button: { type: "web_app", text: "Играть", web_app: { url: WEBAPP_URL } } });
}
const welcome = name => "Привет, " + name + "! 👋\n\nДобро пожаловать в «Мойка & Биржа»:\n🧼 мой машины и прокачивай мойку\n📈 торгуй на бирже\n🌍 проходи миры — назад дороги нет\n🎁 заходи каждый день за бонусом\n👥 приглашай друзей и получай награды\n\nЖми «Играть» 👇";
async function handleUpdate(u) {
  const m = u && u.message;
  if (!m || !m.chat || m.chat.type !== "private" || !m.from || m.from.is_bot) return;
  const name = String(m.from.first_name || "игрок").slice(0, 40);
  const isStart = /^\/start(@\w+)?(\s|$)/.test(String(m.text || ""));
  const body = { chat_id: m.chat.id, text: isStart ? welcome(name) : "Чтобы играть, нажми кнопку ниже 👇" };
  if (WEBAPP_URL) body.reply_markup = { inline_keyboard: [[{ text: "🚗 Играть", web_app: { url: WEBAPP_URL } }]] };
  await tg("sendMessage", body);
}

/* ---------- HTTP ---------- */
function send(res, code, obj) {
  res.writeHead(code, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  res.end(JSON.stringify(obj));
}
function readBody(req) {
  return new Promise((ok, fail) => {
    let n = 0; const ch = [];
    req.on("data", c => {
      n += c.length;
      if (n > MAX_BODY) { fail(Object.assign(new Error("too large"), { code: 413 })); req.destroy(); return; }
      ch.push(c);
    });
    req.on("end", () => {
      try { ok(ch.length ? JSON.parse(Buffer.concat(ch).toString("utf8")) : {}); }
      catch (e) { fail(Object.assign(new Error("bad json"), { code: 400 })); }
    });
    req.on("error", fail);
  });
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, "http://x"), p = url.pathname;
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, x-init-data");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    if (req.method === "OPTIONS") { res.writeHead(204); return res.end(); }

    if (req.method === "GET" && (p === "/" || p === "/index.html")) {
      const html = fs.readFileSync(path.join(__dirname, "index.html"));
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache" });
      return res.end(html);
    }
    if (p === "/health") return send(res, 200, { ok: true });

    // страница статистики для владельца: /admin?key=ADMIN_KEY (открывается в обычном браузере)
    if (p === "/admin") {
      if (!keyOk(url.searchParams.get("key"))) { res.writeHead(403, { "Content-Type": "text/plain; charset=utf-8" }); return res.end("Нужен правильный ключ: /admin?key=..."); }
      const a = adminStats();
      const rows = [["Всего игроков", a.total], ["Играют прямо сейчас", a.online], ["Были за 24 часа", a.day], ["Были за 7 дней", a.week],
        ["Новых за 24 часа", a.new24], ["Новых за 7 дней", a.new7], ["Пришли по рефералке", a.invited], ["Дошли до игры", a.played]];
      const html = '<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="30"><title>Статистика бота</title>' +
        '<style>body{margin:0;background:#0b0d12;color:#fff;font-family:-apple-system,Segoe UI,Roboto,sans-serif;padding:20px}h1{font-size:20px}.g{display:grid;grid-template-columns:1fr 1fr;gap:10px}.c{background:#161b26;border-radius:12px;padding:16px;text-align:center}.c b{display:block;font-size:34px;color:#ffd046}.c span{font-size:12px;color:#94a3b8}small{color:#64748b}</style></head><body><h1>📊 Статистика бота</h1><div class="g">' +
        rows.map(r => '<div class="c"><b>' + r[1] + '</b><span>' + r[0] + '</span></div>').join("") +
        '</div><p><small>Обновляется каждые 30 секунд.</small></p></body></html>';
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
      return res.end(html);
    }
    if (p === "/tg" && req.method === "POST") {
      if (!BOT_TOKEN || req.headers["x-telegram-bot-api-secret-token"] !== WH_SECRET) return send(res, 403, { error: "forbidden" });
      const upd = await readBody(req);
      res.writeHead(200); res.end("ok");
      handleUpdate(upd).catch(e => console.error("update:", e.message));
      return;
    }
    if (!p.startsWith("/api/")) return send(res, 404, { error: "not found" });

    // просмотр статистики из браузера по ключу: /api/admin/stats?key=ADMIN_KEY
    if (p === "/api/admin/stats" && keyOk(url.searchParams.get("key"))) return send(res, 200, adminStats());

    const auth = verifyInitData(req.headers["x-init-data"]);
    if (!auth) return send(res, 401, { error: "unauthorized" });
    const u = touch(auth);

    if (p === "/api/state" && req.method === "GET")
      return send(res, 200, { state: u.state, me: { id: u.id, isAdmin: isAdmin(u.id) }, ref: refInfo(u) });

    if (p === "/api/save" && req.method === "POST") {
      const b = await readBody(req);
      if (!b || typeof b.state !== "object" || b.state === null || Array.isArray(b.state) || !b.state.worlds)
        return send(res, 400, { error: "bad state" });
      u.state = b.state;
      u.stats = computeStats(b.state);
      u.played = true;
      markDirty(u.id);
      return send(res, 200, { ok: true });
    }

    if (p === "/api/ref" && req.method === "GET") return send(res, 200, refInfo(u));

    if (p === "/api/ref/claim" && req.method === "POST") {
      const out = { referrer: u.ref.pending, welcome: !!u.ref.welcome, count: u.ref.count };
      u.ref.pending = 0; u.ref.welcome = false;
      markDirty(u.id, true);
      return send(res, 200, out);
    }

    if (p === "/api/leaderboard" && req.method === "GET") {
      const all = board();
      const me = all.find(x => x.id === u.id);
      return send(res, 200, { top: all.slice(0, 50).map(x => pub(x, u.id)), me: me ? pub(me, u.id) : null, total: all.length });
    }

    if (p === "/api/admin/stats" && req.method === "GET") {
      if (!isAdmin(u.id)) return send(res, 403, { error: "forbidden" });
      return send(res, 200, adminStats());
    }

    return send(res, 404, { error: "not found" });
  } catch (e) {
    send(res, e && e.code === 413 ? 413 : e && e.code === 400 ? 400 : 500, { error: e && e.message });
  }
});

loadAll().then(() => server.listen(PORT, () => { console.log("Сервер запущен на порту " + PORT + (REMOTE ? " (хранилище: Upstash)" : " (хранилище: файл)")); setupBot(); }));
