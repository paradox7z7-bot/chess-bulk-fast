// bulk_fast.mjs — parallel-ready chess.com PGN -> Cloudflare D1 ingestion (v2)
// Replaces wrangler subprocess imports with direct D1 REST API calls:
//   - writes to chess-giga-1..9 distributed by hash%9 (chess-giga primary is write-full)
//   - all 9 DBs flushed IN PARALLEL, chunks of CHUNK_ROWS statements per HTTP request
//   - per-request timeout + exponential backoff retries (locked/503/429/fetch errors)
//   - progress (done archive URLs) stored in Cloudflare KV + local state file,
//     keyed per player+shard: bulkfast::<player>::<shardIndex>/<shardCount>
//     (survives sandbox restarts and GitHub Actions ephemeral runners)
//   - prefetch: next archive downloads while current one parses
//   - in-memory dedup across archives (buffer Map + capped seen Set)
// Player partitioning for parallel runners (local processes or GitHub Actions matrix):
//   PLAYERS=hikaru  SHARD_INDEX/SHARD_COUNT split a player's archive list by position.
// Resume is idempotent: INSERT OR IGNORE on PRIMARY KEY(hash) + progress marking
// only AFTER a successful flush.

import { Chess } from 'chess.js';
import fs from 'node:fs';
import path from 'node:path';
import { hashFen } from './hashfen.mjs';

const CF_TOKEN = process.env.CLOUDFLARE_API_TOKEN || process.env.CF_API_TOKEN || '';
const CF_API = 'https://api.cloudflare.com/client/v4';
const TEST = process.env.TEST === '1';
const SEED = process.env.SEED_FROM_OLD_LOG === '1';
const PLAYERS = (process.env.PLAYERS || 'hikaru').split(',').map((s) => s.trim()).filter(Boolean);
const SHARD_INDEX = parseInt(process.env.SHARD_INDEX || '0', 10);
const SHARD_COUNT = parseInt(process.env.SHARD_COUNT || '1', 10);
const MAX_ARCHIVES = parseInt(process.env.MAX_ARCHIVES || '0', 10); // 0 = all remaining
const MAX_MINUTES = parseFloat(process.env.MAX_MINUTES || '0');    // 0 = unlimited
const FLUSH_ROWS = parseInt(process.env.FLUSH_ROWS || '90000', 10);
const CHUNK_ROWS = parseInt(process.env.CHUNK_ROWS || '2000', 10);
const SEEN_CAP = parseInt(process.env.SEEN_CAP || '1500000', 10);
const REQ_DELAY_MS = parseInt(process.env.REQ_DELAY_MS || '300', 10);
const WRITE_MODE = (process.env.WRITE_MODE || 'd1').toLowerCase(); // 'd1' | 'jsonl'
const OUT_DIR = process.env.OUT_DIR || './out';
const STATE_DIR = process.env.STATE_DIR || (WRITE_MODE === 'jsonl' ? './state_fast_jsonl' : './state_fast');
const LOG_FILE = process.env.LOG_FILE || `bulk_${PLAYERS.join('+')}_${SHARD_INDEX}of${SHARD_COUNT}.log`;

const OVERFLOW = [
  'chess-giga-1', 'chess-giga-2', 'chess-giga-3', 'chess-giga-4', 'chess-giga-5',
  'chess-giga-6', 'chess-giga-7', 'chess-giga-8', 'chess-giga-9',
];
const MAX_MOVES = 5;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const startedAt = Date.now();

const LOG = fs.createWriteStream(LOG_FILE, { flags: 'a' });
function log(...a) { const s = `[${new Date().toISOString()}] ` + a.join(' '); console.log(s); LOG.write(s + '\n'); }

// ---------- PGN parsing (fixed parser from bulk_chesscom.mjs) ----------
const SAN_RE = /^[a-hKQRBN1-8O=x\-+#]+$/;
function isValidSan(t) { return SAN_RE.test(t) && /[a-hO]/.test(t); }

export function parsePgnToMap(pgn, name) {
  const map = new Map();
  const games = pgn.split(/\n(?=\[Event )/).filter((g) => g.includes('[Event'));
  for (const g of games) {
    if (/\[Variant\s+"([^"]+)"\]/i.test(g)) {
      const v = g.match(/\[Variant\s+"([^"]+)"\]/i)[1].toLowerCase();
      if (v !== 'standard' && v !== 'chess') continue;
    }
    try {
      const chess = new Chess();
      let movetext = '';
      for (const line of g.split('\n')) {
        if (line.trim().startsWith('[')) continue; // headers; also drops [%clk ...] lines
        movetext += ' ' + line;
      }
      const tokens = movetext.split(/\s+/).map((t) => t.trim()).filter(Boolean);
      for (const tk of tokens) {
        if (!isValidSan(tk)) continue;
        const fen = chess.fen();
        try { chess.move(tk); } catch { break; }
        const hash = hashFen(fen);
        const ex = map.get(hash);
        if (!ex) map.set(hash, { fen, moves: [tk], name });
        else if (ex.moves.length < MAX_MOVES && !ex.moves.includes(tk)) ex.moves.push(tk);
      }
    } catch { /* skip malformed game */ }
  }
  return map;
}

// ---------- chess.com fetching (with 1-ahead prefetch in main loop) ----------
async function fetchText(url, tries = 4) {
  let lastErr = '';
  for (let a = 1; a <= tries; a++) {
    try {
      const res = await fetch(url, { headers: { 'User-Agent': 'chess-bulk-fast/2.0' } });
      if (res.status === 404) return null;
      if (res.status === 429) { lastErr = '429'; await sleep(2000 * a); continue; }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.text();
    } catch (e) { lastErr = String(e.message || e); await sleep(1200 * a); }
  }
  throw new Error(`fetch failed (${lastErr}) ${url}`);
}

async function getArchives(player) {
  const txt = await fetchText(`https://api.chess.com/pub/player/${player}/games/archives`);
  if (!txt) return [];
  const j = JSON.parse(txt);
  return (j.archives || []).map((a) => (a.endsWith('/pgn') ? a : a + '/pgn')).slice().reverse(); // newest first
}

// ---------- Cloudflare REST API ----------
class DailyLimitError extends Error {}
let ACCOUNT_ID = process.env.CF_ACCOUNT_ID || '';
let DB_IDS = {};
let KV_NS = process.env.KV_NAMESPACE_ID || '';

async function fetchTimeout(url, opts = {}, ms = 60000) {
  const ctl = new AbortController();
  const t = setTimeout(() => ctl.abort(), ms);
  try { return await fetch(url, { ...opts, signal: ctl.signal }); }
  finally { clearTimeout(t); }
}

async function cfJson(pathname, { method = 'GET', body = null, timeoutMs = 60000 } = {}) {
  const res = await fetchTimeout(`${CF_API}${pathname}`, {
    method,
    headers: { Authorization: `Bearer ${CF_TOKEN}`, 'Content-Type': 'application/json' },
    body: body === null ? undefined : (typeof body === 'string' ? body : JSON.stringify(body)),
  }, timeoutMs);
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* non-json */ }
  return { status: res.status, json, text };
}

const DAILY_RE = /daily (row )?(read|write) limit|exceeded.*daily|rows (written|read).*limit|free tier daily/i;
const RETRYABLE_RE = /locked|busy|503|429|try again|temporarily|timeout|timed out|fetch failed|econn|socket|bad gateway/i;

function backoff(attempt) {
  return Math.min(30000, 1000 * 2 ** attempt) + Math.floor(Math.random() * 600);
}

async function d1Query(dbName, sql) {
  const uuid = DB_IDS[dbName];
  if (!uuid) throw new Error(`unknown DB ${dbName}`);
  let lastMsg = '';
  for (let attempt = 0; attempt < 7; attempt++) {
    try {
      const { status, json } = await cfJson(`/accounts/${ACCOUNT_ID}/d1/database/${uuid}/query`,
        { method: 'POST', body: { sql, params: [] }, timeoutMs: 90000 });
      if (json && json.success) return json.result || [];
      const msgs = ((json && json.errors) || []).map((e) => e.message || '').join(' | ');
      lastMsg = `HTTP ${status} ${msgs}`.trim();
      if (DAILY_RE.test(lastMsg)) throw new DailyLimitError(lastMsg);
      if (!RETRYABLE_RE.test(lastMsg) && attempt >= 2) break;
      if (RETRYABLE_RE.test(lastMsg) || attempt < 2) { await sleep(backoff(attempt)); continue; }
      break;
    } catch (e) {
      if (e instanceof DailyLimitError) throw e;
      lastMsg = String(e.message || e);
      if (attempt >= 6) break;
      await sleep(backoff(attempt));
    }
  }
  throw new Error(`D1 query failed on ${dbName}: ${lastMsg.slice(0, 400)}`);
}

async function setupCloudflare() {
  if (!CF_TOKEN) throw new Error('CLOUDFLARE_API_TOKEN/CF_API_TOKEN not set');
  if (!ACCOUNT_ID) {
    const { json } = await cfJson('/accounts');
    const accs = (json && json.result) || [];
    if (!accs.length) throw new Error('no Cloudflare account visible to token');
    ACCOUNT_ID = accs[0].id;
  }
  const { json } = await cfJson(`/accounts/${ACCOUNT_ID}/d1/database`);
  for (const d of (json.result || [])) DB_IDS[d.name] = d.uuid || d.id;
  for (const n of OVERFLOW) if (!DB_IDS[n]) throw new Error(`DB ${n} not found`);
  if (!KV_NS) {
    const { json: kv } = await cfJson(`/accounts/${ACCOUNT_ID}/storage/kv/namespaces`);
    const ns = (kv.result || []).find((x) => /BOOK_CACHE/.test(x.title || '') && !/preview/.test(x.title || ''));
    if (ns) KV_NS = ns.id;
  }
  log(`CF account=${ACCOUNT_ID} dbs=${OVERFLOW.length} kv_ns=${KV_NS || '(none)'}`);
}

// ---------- progress state (KV + local file), per player+shard ----------
function stateKey(player) { return `${WRITE_MODE === 'jsonl' ? 'bulkfast_jsonl' : 'bulkfast'}::${player}::${SHARD_INDEX}/${SHARD_COUNT}`; }
function stateFile(player) { return path.join(STATE_DIR, `${player}_${SHARD_INDEX}of${SHARD_COUNT}.json`); }
const doneByPlayer = new Map(); // player -> Set<url>
const lastSaveAt = new Map();

async function kvGet(key) {
  if (!KV_NS) return null;
  const res = await fetchTimeout(
    `${CF_API}/accounts/${ACCOUNT_ID}/storage/kv/namespaces/${KV_NS}/values/${encodeURIComponent(key)}`,
    { headers: { Authorization: `Bearer ${CF_TOKEN}` } }, 30000);
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`KV GET HTTP ${res.status}`);
  return await res.text();
}
async function kvPut(key, value) {
  if (!KV_NS) return;
  const res = await fetchTimeout(
    `${CF_API}/accounts/${ACCOUNT_ID}/storage/kv/namespaces/${KV_NS}/values/${encodeURIComponent(key)}`,
    { method: 'PUT', headers: { Authorization: `Bearer ${CF_TOKEN}`, 'Content-Type': 'text/plain' }, body: value }, 30000);
  if (!res.ok) throw new Error(`KV PUT HTTP ${res.status}`);
}

async function loadState(player) {
  const set = new Set();
  try {
    const txt = await kvGet(stateKey(player));
    if (txt) { const j = JSON.parse(txt); for (const u of (j.done || [])) set.add(u); }
  } catch (e) { log(`[state] KV load failed ${player}: ${e.message} (continuing with local/none)`); }
  try {
    const j = JSON.parse(fs.readFileSync(stateFile(player), 'utf8'));
    for (const u of (j.done || [])) set.add(u);
  } catch { /* no local state yet */ }
  doneByPlayer.set(player, set);
  return set;
}

async function saveState(player, force = false) {
  const now = Date.now();
  if (!force && now - (lastSaveAt.get(player) || 0) < 45000) return; // throttle; crash window = reprocess a few archives
  lastSaveAt.set(player, now);
  const set = doneByPlayer.get(player) || new Set();
  const payload = JSON.stringify({ v: 1, player, shard: `${SHARD_INDEX}/${SHARD_COUNT}`, updated: new Date().toISOString(), done: [...set] });
  try { await kvPut(stateKey(player), payload); } catch (e) { log(`[state] KV save failed ${player}: ${e.message}`); }
  try {
    fs.mkdirSync(STATE_DIR, { recursive: true });
    fs.writeFileSync(stateFile(player), payload);
  } catch (e) { log(`[state] local save failed ${player}: ${e.message}`); }
}

// ---------- buffered writer: Map dedup, parallel flush across 9 DBs ----------
let bufMap = new Map();       // hash(number) -> {fen, moves, name}
let seenSet = new Set();      // hashes already sent this run (capped)
let pendingDone = [];         // {player,url} merged since last flush
let totalNew = 0;
let flushPart = 0;
let archivesThisRun = 0;
let uniqueSeenThisRun = 0;

function addEntries(map, player, url) {
  uniqueSeenThisRun += map.size;
  for (const [hash, e] of map) {
    const ex = bufMap.get(hash);
    if (ex) {
      for (const m of e.moves) if (ex.moves.length < MAX_MOVES && !ex.moves.includes(m)) ex.moves.push(m);
      continue;
    }
    if (seenSet.has(hash)) continue; // already flushed in this run; INSERT OR IGNORE would skip anyway
    bufMap.set(hash, e);
    seenSet.add(hash);
  }
  if (seenSet.size > SEEN_CAP) { seenSet.clear(); log(`[seen] cap ${SEEN_CAP} reached, cleared (dedup window resets)`); }
  pendingDone.push({ player, url });
}

function esc(s) { return String(s).replace(/'/g, "''"); }
function targetDb(hash) { return OVERFLOW[Number(hash) % OVERFLOW.length]; }

async function flush(forceMark = true) {
  // mark pending archives done even if buffer is empty (all duplicates / empty archive)
  const markDone = async () => {
    if (!forceMark || !pendingDone.length) return;
    const players = new Set();
    for (const { player, url } of pendingDone) {
      if (!doneByPlayer.has(player)) doneByPlayer.set(player, new Set());
      doneByPlayer.get(player).add(url);
      players.add(player);
    }
    pendingDone = [];
    for (const p of players) await saveState(p);
  };
  if (!bufMap.size) { await markDone(); return; }

  if (WRITE_MODE === 'jsonl') {
    // Lossless export instead of D1 writes (used when the D1 account storage cap is reached).
    // One .jsonl part file per flush; progress keys are namespaced separately (bulkfast_jsonl::)
    // so a later D1 run still sees these archives as not-yet-loaded.
    const rows = [...bufMap.entries()];
    bufMap = new Map();
    fs.mkdirSync(OUT_DIR, { recursive: true });
    flushPart++;
    const file = `part_${String(flushPart).padStart(3, '0')}.jsonl`;
    const lines = rows.map(([h, e]) => JSON.stringify({ h, fen: e.fen, m: e.moves, n: e.name })).join('\n') + '\n';
    fs.writeFileSync(path.join(OUT_DIR, file), lines);
    totalNew += rows.length;
    log(`  [export] file=${file} rows=${rows.length} totalExported=${totalNew}`);
    await markDone();
    return;
  }

  const byDb = new Map();
  for (const [hash, e] of bufMap) {
    const db = targetDb(hash);
    if (!byDb.has(db)) byDb.set(db, []);
    byDb.get(db).push([hash, e]);
  }
  bufMap = new Map();

  const flushDb = async (db, rows) => {
    let changes = 0;
    for (let i = 0; i < rows.length; i += CHUNK_ROWS) {
      const slice = rows.slice(i, i + CHUNK_ROWS);
      let sql = '';
      for (const [hash, e] of slice) {
        sql += `INSERT OR IGNORE INTO book (hash, fen, moves, name) VALUES ('${hash}', '${esc(e.fen)}', '${esc(JSON.stringify(e.moves))}', '${esc(e.name || 'bulk')}');\n`;
      }
      const result = await d1Query(db, sql);
      const items = Array.isArray(result) ? result : [result];
      for (const it of items) changes += Number((it && it.meta && it.meta.changes) || 0);
    }
    return changes;
  };

  const perDb = await Promise.all([...byDb.entries()].map(([db, rows]) => flushDb(db, rows)));
  totalNew += perDb.reduce((a, b) => a + b, 0);
  log(`  [flush] rows=${[...byDb.values()].reduce((a, r) => a + r.length, 0)} new=${perDb.reduce((a, b) => a + b, 0)} totalNew=${totalNew}`);
  await markDone();
}

// ---------- seed progress from old sequential run's log (one-off migration) ----------
async function seedFromOldLog() {
  const oldLogPath = process.env.OLD_LOG || './bulk.log';
  const oldLog = fs.readFileSync(oldLogPath, 'utf8');
  const counts = {};
  const notFound = new Set();
  for (const line of oldLog.split('\n')) {
    const m = line.match(/^\[([a-z]+)\]/);
    if (m) counts[m[1]] = (counts[m[1]] || 0) + 1;
    if (line.includes('[pgn 404]')) notFound.add(line.trim().split(/\s+/).pop());
  }
  log(`seed: old counts=${JSON.stringify(counts)} notFound=${[...notFound].join(',')}`);
  for (const player of PLAYERS) {
    const urls = await getArchives(player);
    const successes = urls.filter((u) => !notFound.has(u));
    const n = Math.max(0, (counts[player] || 0) - 1); // redo each player's last archive (buffer may not have flushed)
    const seed = successes.slice(0, n);
    for (const sc of [1, 2]) {
      for (let si = 0; si < sc; si++) {
        const key = `bulkfast::${player}::${si}/${sc}`;
        const payload = JSON.stringify({ v: 1, player, shard: `${si}/${sc}`, updated: new Date().toISOString(), done: seed });
        await kvPut(key, payload);
        try { fs.mkdirSync(STATE_DIR, { recursive: true }); fs.writeFileSync(path.join(STATE_DIR, `${player}_${si}of${sc}.json`), payload); } catch {}
      }
    }
    log(`seed: ${player} old_successes=${counts[player] || 0} seeded_done=${seed.length} (redo last 1)`);
  }
  log('SEED DONE');
}

// ---------- main ----------
async function main() {
  log(`START_FAST players=${PLAYERS.join(',')} shard=${SHARD_INDEX}/${SHARD_COUNT} flushRows=${FLUSH_ROWS} chunk=${CHUNK_ROWS} test=${TEST} seed=${SEED} maxMinutes=${MAX_MINUTES} write=${WRITE_MODE}`);
  if (!TEST) await setupCloudflare();
  if (SEED) { await seedFromOldLog(); process.exit(0); }

  try {
    for (const player of PLAYERS) {
      const done = TEST ? new Set() : await loadState(player);
      let queue = await getArchives(player);
      log(`player ${player}: ${queue.length} archives total, ${done.size} already done`);
      queue = queue.filter((u, i) => i % SHARD_COUNT === SHARD_INDEX).filter((u) => !done.has(u));
      if (MAX_ARCHIVES > 0) queue = queue.slice(0, MAX_ARCHIVES);
      log(`player ${player}: queue=${queue.length} (shard ${SHARD_INDEX}/${SHARD_COUNT})`);

      let pendingFetch = queue.length ? fetchText(queue[0]) : null;
      for (let qi = 0; qi < queue.length; qi++) {
        const url = queue[qi];
        if (MAX_MINUTES > 0 && (Date.now() - startedAt) / 60000 > MAX_MINUTES) {
          log(`TIME BUDGET ${MAX_MINUTES}min reached — flushing and stopping cleanly`);
          break;
        }
        let pgn = null;
        try { pgn = pendingFetch ? await pendingFetch : await fetchText(url); }
        catch (e) { log(`[fetch error] ${url}: ${e.message} — stopping player`); break; }
        pendingFetch = qi + 1 < queue.length ? fetchText(queue[qi + 1]) : null; // prefetch next
        if (pgn === null) {
          log(`[pgn 404] ${url}`);
          if (!TEST) { done.add(url); pendingDone.push({ player, url }); await saveState(player, true); }
          continue;
        }
        const map = parsePgnToMap(pgn, player);
        if (TEST) {
          log(`[TEST] ${player} ${url.split('/').slice(-3).join('/')} positions=${map.size}`);
          archivesThisRun++;
          await sleep(REQ_DELAY_MS);
          continue;
        }
        addEntries(map, player, url);
        archivesThisRun++;
        log(`[${player}] archive=${url.split('/').slice(-3).join('/')} unique=${map.size} buf=${bufMap.size} totalNew=${totalNew} archivesRun=${archivesThisRun}`);
        if (bufMap.size >= FLUSH_ROWS) await flush();
        await sleep(REQ_DELAY_MS);
      }
      if (!TEST) { await flush(); await saveState(player, true); }
    }
  } catch (e) {
    if (e instanceof DailyLimitError) {
      log(`STOPPED on daily limit: ${e.message} — re-run resumes via KV progress (INSERT OR IGNORE safe)`);
      try { for (const p of PLAYERS) await saveState(p, true); } catch {}
      process.exit(4);
    }
    log(`FATAL: ${e.stack || e.message}`);
    process.exit(1);
  }
  log(`DONE_FAST archivesThisRun=${archivesThisRun} uniqueSeen=${uniqueSeenThisRun} totalNew=${totalNew} elapsedMin=${((Date.now() - startedAt) / 60000).toFixed(1)}`);
}

if (import.meta.url === `file://${process.argv[1]}`) main();
