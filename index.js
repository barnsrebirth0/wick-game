// Wick game server: one shared game room (Durable Object) for everyone.
// Payouts switched on 26 Dec 2026.
// - Live SOL price from Coinbase (WebSocket, REST fallback)
// - 15-minute rounds, 1,000 free points each round
// - Taps are checked here, never trusted from the browser
// - Top 5 paid in SOL from the payout wallet at the end of each round
//   (test mode until PAYOUTS_LIVE = "true", PAYOUT_KEY is set and TOKEN_MINT is set)

const ROOM_NAME = "main3";
const CODE_VER = "v5"; // change on every deploy so old room code restarts itself // bump to force a fresh game room after a deploy
const WICK_MINT = "CdTFLYrnMkt9Mh5p97EHC6DXq12FzA15ZgN5TFqNpump"; // $WICK CA (TOKEN_MINT var overrides)
const ROUND_MS = 15 * 60 * 1000;
const START_POINTS = 1000;
const STAKES = [10, 25, 50, 100];
const DT_MS = 1600;              // one column of orbs
const LOCK_MS = 600;             // can't tap a column that starts within this time
const SAMPLE_MS = 100;           // price sampled this often
const HISTORY_MS = 40000;        // price history kept / sent to new players
const ORBS_PER_COL = 5;
const SHARES = [0.35, 0.25, 0.18, 0.12, 0.10];
const REF_BONUS = 100;
const MAX_TAPS_PER_SEC = 10;
const CHAT_GAP_MS = 2000;

const BANNED = [/\bru+g+(s|ged|ging|pull)?\b/i, /\bsc[a@]m+(s|mer|my)?\b/i, /\bhoney ?pot\b/i, /\bjeet/i, /\bdump(ing|ed)?\b/i, /\bdev (sold|dumped)\b/i,
  /n+[i1!|]+[gq]+[e3a@]*r*/i, /\bf+[a@4]+g+/i, /\bretard/i, /\bk[i1]ke/i, /\bch[i1]nk/i, /\bsp[i1]c\b/i, /\btr[a@]nn/i, /\bc[u*]nt/i];
const blocked = txt => BANNED.some(r => r.test(String(txt).replace(/[\s._-]+/g, " ")));

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function b58decode(s) {
  let bytes = [0];
  for (const ch of s) {
    const v = B58.indexOf(ch); if (v < 0) throw new Error("bad base58");
    let carry = v;
    for (let i = 0; i < bytes.length; i++) { carry += bytes[i] * 58; bytes[i] = carry & 255; carry >>= 8; }
    while (carry) { bytes.push(carry & 255); carry >>= 8; }
  }
  for (const ch of s) { if (ch === "1") bytes.push(0); else break; }
  return new Uint8Array(bytes.reverse());
}
function b58encode(buf) {
  let digits = [0];
  for (const byte of buf) {
    let carry = byte;
    for (let i = 0; i < digits.length; i++) { carry += digits[i] << 8; digits[i] = carry % 58; carry = (carry / 58) | 0; }
    while (carry) { digits.push(carry % 58); carry = (carry / 58) | 0; }
  }
  let out = ""; for (const byte of buf) { if (byte === 0) out += "1"; else break; }
  for (let i = digits.length - 1; i >= 0; i--) out += B58[digits[i]];
  return out;
}
const validAddress = a => { try { return typeof a === "string" && /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(a) && b58decode(a).length === 32; } catch { return false; } };

// seeded random so every orb layout is decided once, on the server
function rnd(n) { const x = Math.sin(n * 127.1 + 311.7) * 43758.5453; return x - Math.floor(x); }

function multFor(rowMid, colMidMs, nowMs, price, step) {
  const c = Math.max(0.3, (colMidMs - nowMs) / DT_MS), r = Math.abs(rowMid - price) / step;
  const sig = 1.15 * Math.sqrt(c) + 0.55;
  const prob = Math.min(0.85, Math.exp(-(r * r) / (2 * sig * sig)) * 0.85 + 0.008);
  const m = Math.min(250, Math.max(1.1, 0.9 / prob));
  return m < 10 ? Math.round(m * 10) / 10 : Math.round(m);
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const id = env.ROOM.idFromName(ROOM_NAME);
    const room = env.ROOM.get(id);
    if (url.pathname === "/ws" || url.pathname === "/state" || url.pathname === "/health") { const r2 = new Request(req); r2.headers.set("x-wick-ver", CODE_VER); return room.fetch(r2); }
    return new Response("Wick game server is running.", { headers: { "content-type": "text/plain" } });
  },
  async scheduled(event, env) {
    // wakes the room every 15 minutes so rounds close and payouts run even with nobody online
    const room = env.ROOM.get(env.ROOM.idFromName(ROOM_NAME));
    await room.fetch("https://internal/tick", { headers: { "x-wick-ver": CODE_VER } });
  }
};

export class GameRoom {
  constructor(state, env) {
    this.state = state; this.env = env;
    this.R = env.ROUND_SECONDS ? +env.ROUND_SECONDS * 1000 : ROUND_MS;
    this.sockets = new Map();      // ws -> {pid, taps:[times], lastChat}
    this.players = new Map();      // pid -> {pid, name, look, wallet, ref, code, points, roundId, refPaid:Set}
    this.codes = new Map();        // invite code -> pid
    this.price = 0; this.lastFeed = 0;
    this.hist = [];                // [t, p]
    this.orbs = new Map();         // col -> rows[]
    this.bets = [];                // open bets
    this.chat = [];
    this.step = 0.03;
    this.roundId = Math.floor(Date.now() / this.R);
    this.payouts = [];             // recent payout records
    this.paidTotal = 0;            // lamports
    this.potLamports = 0;
    this.feedWs = null; this.timer = null; this.lastBoard = "";
    this.ready = this.state.blockConcurrencyWhile(() => this.load());
  }

  async load() {
    const saved = await this.state.storage.get(["players", "chat", "payouts", "paidTotal", "roundId"]);
    for (const p of saved.get("players") || []) { p.refPaid = new Set(); if (typeof p.points !== "number") p.points = START_POINTS; this.players.set(p.pid, p); if (p.code) this.codes.set(p.code, p.pid); }
    this.chat = saved.get("chat") || [];
    this.payouts = saved.get("payouts") || [];
    this.paidTotal = saved.get("paidTotal") || 0;
    const lastRound = saved.get("roundId");
    if (lastRound && lastRound < this.roundId) this.roundId = lastRound; // the next tick closes that round and pays it
  }

  async save() {
    const players = [...this.players.values()].map(({ refPaid, ...p }) => p);
    await this.state.storage.put({ players, chat: this.chat.slice(-50), payouts: this.payouts.slice(-40), paidTotal: this.paidTotal, roundId: this.roundId });
  }

  // ---------- price feed ----------
  async startFeed() {
    if (this.env.MOCK_PRICE === "true") { this.mock = true; if (!this.price) this.price = 61.2; return; }
    if (this.feedWs || this.connecting) return;
    this.connecting = true;
    try {
      const resp = await fetch("https://ws-feed.exchange.coinbase.com", { headers: { Upgrade: "websocket" } });
      const ws = resp.webSocket; if (!ws) throw new Error("no websocket");
      ws.accept();
      ws.send(JSON.stringify({ type: "subscribe", product_ids: ["SOL-USD"], channels: ["ticker"] }));
      ws.addEventListener("message", ev => { try { const m = JSON.parse(ev.data); if (m.type === "ticker" && m.price) { this.price = +m.price; this.lastFeed = Date.now(); } } catch {} });
      const drop = () => { if (this.feedWs === ws) this.feedWs = null; };
      ws.addEventListener("close", drop); ws.addEventListener("error", drop);
      this.feedWs = ws;
    } catch (e) { this.feedWs = null; }
    this.connecting = false;
  }
  async restPrice() {
    try { const r = await fetch("https://api.coinbase.com/v2/prices/SOL-USD/spot"); const j = await r.json(); const p = +j.data.amount; if (p > 0) { this.price = p; this.lastFeed = Date.now(); } } catch {}
  }

  // ---------- main loop (runs while anyone is connected) ----------
  ensureLoop() {
    if (this.timer) return;
    this.startFeed();
    let n = 0;
    this.timer = setInterval(() => {
      n++;
      if (!this.sockets.size) { clearInterval(this.timer); this.timer = null; return; }
      const now = Date.now();
      if (this.mock) { this.price += (Math.random() - 0.5) * 0.028 + (61.2 - this.price) * 0.002; if (Math.random() < 0.004) this.price += (Math.random() < .5 ? -1 : 1) * (0.1 + Math.random() * 0.2); this.lastFeed = now; }
      else if (now - this.lastFeed > 3000 && n % 15 === 0) { this.restPrice(); if (!this.feedWs) this.startFeed(); }
      if (!this.price) return;
      const prev = this.hist[this.hist.length - 1];
      this.hist.push([now, this.price]);
      while (this.hist.length && this.hist[0][0] < now - HISTORY_MS) this.hist.shift();
      if (prev) this.resolve(prev, [now, this.price]);
      if (!this.stepSet && this.hist.length >= 250 && !this.bets.length) this.setStepFromVolatility();
      this.makeOrbs(now);
      if (n % 2 === 0) this.broadcast({ t: "tick", h: this.hist.slice(-2) });
      if (n % 10 === 0) this.sendBoard();
      if (n % 600 === 1 && this.live()) this.refreshBalance();
      const rid = Math.floor(now / this.R);
      if (rid !== this.roundId) this.closeRound(this.roundId, rid);
    }, SAMPLE_MS);
  }

  makeOrbs(now) {
    const ahead = Math.floor((now + 12000) / DT_MS);
    for (let col = Math.floor(now / DT_MS); col <= ahead; col++) {
      if (this.orbs.has(col)) continue;
      const base = Math.round(this.price / this.step), rows = new Set();
      const spread = 2 + Math.min(10, ((col * DT_MS - now) / DT_MS) * 2);
      for (let i = 0; rows.size < ORBS_PER_COL && i < 40; i++) rows.add(base + Math.round((rnd(col * 13 + i) - 0.5) * 2 * spread));
      const list = [...rows];
      this.orbs.set(col, list);
      this.broadcast({ t: "orbs", col, rows: list });
    }
    for (const col of this.orbs.keys()) if ((col + 1) * DT_MS < now - HISTORY_MS) this.orbs.delete(col);
  }

  resolve(a, b) {
    const [ta, pa] = a, [tb, pb] = b, lo = Math.min(pa, pb), hi = Math.max(pa, pb);
    const keep = [];
    for (const bet of this.bets) {
      const t0 = bet.col * DT_MS, t1 = t0 + DT_MS, p0 = bet.row * this.stepAt(bet), p1 = p0 + this.stepAt(bet);
      if (tb >= t0 && ta <= t1 && hi >= p0 && lo <= p1) {
        const pl = this.players.get(bet.pid);
        const win = Math.round(bet.stake * bet.m);
        if (pl && pl.roundId === bet.roundId) { pl.points += win; this.saveSoon(); }
        this.toPlayer(bet.pid, { t: "result", id: bet.id, won: true, win, points: pl ? pl.points : 0, m: bet.m });
      } else if (ta > t1) {
        const pl = this.players.get(bet.pid);
        this.toPlayer(bet.pid, { t: "result", id: bet.id, won: false, points: pl ? pl.points : 0 });
      } else keep.push(bet);
    }
    this.bets = keep;
  }
  stepAt(bet) { return bet.step; }

  // ---------- rounds ----------
  setStepFromVolatility() {
    // step ~ typical move per column, so multipliers stay fair whatever SOL is doing
    const h = this.hist; if (h.length < 50) return;
    const moves = [];
    for (let i = 16; i < h.length; i += 16) moves.push(Math.abs(h[i][1] - h[i - 16][1]));
    const avg = moves.reduce((s, v) => s + v, 0) / moves.length;
    const min = this.price * 0.0001, max = this.price * 0.002;
    this.step = +Math.min(max, Math.max(min, avg * 1.1)).toPrecision(2);
    this.orbs.clear(); this.stepSet = true;
    this.broadcast({ t: "step", step: this.step });
  }

  async closeRound(oldId, newId) {
    this.roundId = newId;
    const ranked = [...this.players.values()].filter(p => p.roundId === oldId && p.played && p.wallet).sort((a, b) => b.points - a.points);
    // one payout per wallet
    const seen = new Set(), top = [];
    for (const p of ranked) { if (seen.has(p.wallet)) continue; seen.add(p.wallet); top.push(p); if (top.length === 5) break; }
    for (const p of this.players.values()) { p.points = START_POINTS; p.roundId = newId; p.refPaid = new Set(); p.played = false; }
    this.bets = [];
    this.setStepFromVolatility();
    this.broadcast({ t: "round", roundEnd: (newId + 1) * this.R, step: this.step, points: START_POINTS });
    await this.save();
    if (top.length) await this.payRound(oldId, top);
  }

  // ---------- payouts ----------
  mint() { return this.env.TOKEN_MINT || WICK_MINT; }
  live() { return this.env.PAYOUTS_LIVE === "true" && this.env.PAYOUT_KEY && this.mint(); }
  rpcUrls() { return (this.env.RPC_URL || "https://api.mainnet-beta.solana.com,https://solana-rpc.publicnode.com").split(","); }
  async rpc(method, params) {
    let last;
    for (const u of this.rpcUrls()) {
      try {
        const r = await fetch(u.trim(), { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) });
        const j = await r.json(); if (j.error) throw new Error(j.error.message || "rpc error"); return j.result;
      } catch (e) { last = e; }
    }
    throw last;
  }
  async signer() {
    if (this._signer) return this._signer;
    const raw = b58decode(this.env.PAYOUT_KEY.trim());
    const seed = raw.slice(0, 32);
    const pkcs8 = new Uint8Array([0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20, ...seed]);
    const key = await crypto.subtle.importKey("pkcs8", pkcs8, { name: "Ed25519" }, false, ["sign"]);
    const pub = raw.length === 64 ? raw.slice(32) : null;
    this._signer = { key, pub, address: pub ? b58encode(pub) : null };
    return this._signer;
  }
  async walletBalance() {
    if (!this.env.PAYOUT_KEY) return 0;
    const s = await this.signer(); if (!s.address) return 0;
    const r = await this.rpc("getBalance", [s.address, { commitment: "confirmed" }]); return r.value || 0;
  }
  async holds(wallet) {
    const mint = this.mint(); if (!mint) return false;
    const r = await this.rpc("getTokenAccountsByOwner", [wallet, { mint }, { encoding: "jsonParsed", commitment: "confirmed" }]);
    let total = 0; for (const a of r.value || []) total += +(a.account.data.parsed.info.tokenAmount.uiAmount || 0);
    return total >= +(this.env.MIN_HOLD || 1);
  }
  async transfer(to, lamports) {
    const s = await this.signer();
    const { value } = await this.rpc("getLatestBlockhash", [{ commitment: "confirmed" }]);
    const bh = b58decode(value.blockhash), from = s.pub, dest = b58decode(to), sys = new Uint8Array(32);
    const data = new Uint8Array(12); const dv = new DataView(data.buffer); dv.setUint32(0, 2, true); dv.setBigUint64(4, BigInt(lamports), true);
    const msg = new Uint8Array([1, 0, 1, 3, ...from, ...dest, ...sys, ...bh, 1, 2, 2, 0, 1, 12, ...data]);
    const sig = new Uint8Array(await crypto.subtle.sign("Ed25519", s.key, msg));
    const tx = new Uint8Array([1, ...sig, ...msg]);
    let bin = ""; for (const x of tx) bin += String.fromCharCode(x);
    return await this.rpc("sendTransaction", [btoa(bin), { encoding: "base64", preflightCommitment: "confirmed" }]);
  }
  async payRound(roundId, top) {
    const record = { round: roundId, at: Date.now(), test: !this.live(), winners: [] };
    try {
      let pot = 0;
      if (this.live()) {
        const bal = await this.walletBalance();
        const reserve = 3000000; // keep 0.003 SOL for fees
        pot = Math.max(0, Math.floor((bal - reserve) * +(this.env.POT_SHARE || 0.1)));
      } else pot = 100000000; // pretend 0.1 SOL in test mode
      record.pot = pot;
      for (let i = 0; i < top.length; i++) {
        const p = top[i], amount = Math.floor(pot * SHARES[i]);
        const w = { place: i + 1, name: p.name, wallet: p.wallet, points: p.points, lamports: amount };
        if (!this.live()) { w.status = "test"; }
        else if (amount < 1000000) { w.status = "too small"; }
        else {
          try {
            if (!(await this.holds(p.wallet))) w.status = "no $WICK";
            else { w.sig = await this.transfer(p.wallet, amount); w.status = "paid"; this.paidTotal += amount; }
          } catch (e) { w.status = "failed"; w.error = String(e.message || e).slice(0, 120); }
        }
        record.winners.push(w);
      }
    } catch (e) { record.error = String(e.message || e).slice(0, 120); }
    this.payouts.push(record);
    await this.save();
    this.broadcast({ t: "payout", record: this.maskRecord(record), paidTotal: this.paidTotal });
    if (this.live()) this.refreshBalance();
  }

  // ---------- messaging ----------
  broadcast(obj) { const s = JSON.stringify(obj); for (const ws of this.sockets.keys()) { try { ws.send(s); } catch {} } }
  toPlayer(pid, obj) { const s = JSON.stringify(obj); for (const [ws, c] of this.sockets) if (c.pid === pid) { try { ws.send(s); } catch {} } }
  online() { return new Set([...this.sockets.values()].map(c => c.pid).filter(Boolean)).size; }
  ranking() { return [...this.players.values()].filter(p => p.roundId === this.roundId && p.played).sort((a, b) => b.points - a.points); }
  board(r) { return (r || this.ranking()).slice(0, 5).map(p => ({ name: p.name, look: p.look, points: p.points, wallet: !!p.wallet })); }
  sendBoard() {
    const r = this.ranking(), top = this.board(r), online = this.online(), pot = this.potEstimate();
    const key = JSON.stringify([top, online, pot, r.map(p => p.pid + p.points)]); if (key === this.lastBoard) return; this.lastBoard = key;
    const rank = new Map(r.map((p, i) => [p.pid, i + 1]));
    for (const [ws, c] of this.sockets) { try { ws.send(JSON.stringify({ t: "board", top, online, pot, rank: rank.get(c.pid) || 0, players: r.length })); } catch {} }
  }
  potEstimate() {
    if (!this.live()) return { lamports: 100000000, test: true };
    return { lamports: Math.max(0, Math.floor(((this.balance || 0) - 3000000) * +(this.env.POT_SHARE || 0.1))), test: false };
  }
  async refreshBalance() { try { this.balance = await this.walletBalance(); this.balErr = null; } catch (e) { this.balErr = String(e && e.message || e).slice(0, 120); } }
  maskRecord(r) { return { ...r, winners: r.winners.map(({ wallet, error, ...w }) => ({ ...w, wallet: wallet.slice(0, 4) + "..." + wallet.slice(-4) })) }; }
  publicPayouts() { return this.payouts.slice(-10).map(r => this.maskRecord(r)); }

  // ---------- HTTP / WebSocket ----------
  async fetch(req) {
    const want = req.headers.get("x-wick-ver");
    if (want && want !== CODE_VER) { // new code deployed: drop players so they reconnect to a fresh copy
      for (const ws of this.sockets.keys()) { try { ws.close(1012, "update"); } catch {} }
      try { await this.save(); } catch {}
      try { this.state.abort("new version"); } catch {}
      return new Response("updating, reconnect", { status: 503 });
    }
    await this.ready;
    const url = new URL(req.url);
    if (url.pathname === "/tick") { const rid = Math.floor(Date.now() / this.R); if (rid !== this.roundId) await this.closeRound(this.roundId, rid); return new Response("ok"); }
    if (url.pathname === "/health") { if (this.live()) await this.refreshBalance(); let addr = null, keyLen = 0; try { keyLen = b58decode(this.env.PAYOUT_KEY.trim()).length; addr = (await this.signer()).address; } catch (e) { addr = "err: " + String(e.message || e).slice(0, 60); } return Response.json({ ok: true, ver: "v5", payoutWallet: addr, keyLen, balanceSOL: (this.balance || 0) / 1e9, balErr: this.balErr || null, price: this.price, online: this.online(), live: !!this.live(), step: this.step, envLive: this.env.PAYOUTS_LIVE || null, hasKey: !!this.env.PAYOUT_KEY, envMint: !!this.env.TOKEN_MINT, potShare: this.env.POT_SHARE || null }); }
    if (url.pathname === "/state") return Response.json({ online: this.online(), roundEnd: (this.roundId + 1) * this.R, payouts: this.publicPayouts(), paidTotal: this.paidTotal });
    if (req.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    this.sockets.set(server, { pid: null, taps: [], lastChat: 0 });
    server.addEventListener("message", ev => this.onMessage(server, ev.data));
    const bye = () => { this.sockets.delete(server); this.sendBoard(); };
    server.addEventListener("close", bye); server.addEventListener("error", bye);
    this.ensureLoop();
    return new Response(null, { status: 101, webSocket: client });
  }

  onMessage(ws, raw) {
    let m; try { m = JSON.parse(raw); } catch { return; }
    const c = this.sockets.get(ws); if (!c) return;
    if (m.t === "hello") return this.hello(ws, c, m);
    const p = c.pid && this.players.get(c.pid); if (!p) return;
    if (m.t === "profile") {
      if (typeof m.name === "string") { const n = m.name.trim().slice(0, 16); if (n && !blocked(n)) p.name = n; }
      if (m.look && [m.look.col, m.look.face, m.look.hat].every(v => Number.isInteger(v) && v >= 0 && v < 8)) p.look = { col: m.look.col, face: m.look.face, hat: m.look.hat };
      ws.send(JSON.stringify({ t: "profile", name: p.name, look: p.look })); this.saveSoon(); return;
    }
    if (m.t === "wallet") {
      if (m.addr === null) { p.wallet = null; ws.send(JSON.stringify({ t: "wallet", ok: true, addr: null })); this.saveSoon(); return; }
      if (!validAddress(m.addr)) { ws.send(JSON.stringify({ t: "wallet", ok: false, reason: "That doesn't look like a Solana address." })); return; }
      p.wallet = m.addr; ws.send(JSON.stringify({ t: "wallet", ok: true, addr: p.wallet })); this.saveSoon(); return;
    }
    if (m.t === "tap") return this.tap(ws, c, p, m);
    if (m.t === "chat") {
      const now = Date.now(), text = String(m.text || "").trim().slice(0, 120);
      if (!text) return;
      if (now - c.lastChat < CHAT_GAP_MS) { ws.send(JSON.stringify({ t: "chatErr", reason: "Slow down a little." })); return; }
      if (blocked(text) || blocked(p.name)) { ws.send(JSON.stringify({ t: "chatErr", reason: "That message has a banned word, so it wasn't sent." })); return; }
      c.lastChat = now;
      const msg = { name: p.name, look: p.look, text, at: now };
      this.chat.push(msg); if (this.chat.length > 60) this.chat.shift();
      this.broadcast({ t: "chat", msg }); this.saveSoon(); return;
    }
  }

  hello(ws, c, m) {
    let pid = typeof m.pid === "string" && /^[a-z0-9]{12,32}$/.test(m.pid) ? m.pid : null;
    if (!pid) pid = crypto.randomUUID().replace(/-/g, "").slice(0, 20);
    let p = this.players.get(pid);
    if (!p) {
      let code; do { code = Math.random().toString(36).slice(2, 8); } while (this.codes.has(code));
      p = { pid, name: "player", look: { col: 0, face: 0, hat: 0 }, wallet: null, ref: null, code, points: START_POINTS, roundId: this.roundId, refPaid: new Set(), played: false };
      if (typeof m.ref === "string" && this.codes.has(m.ref)) p.ref = this.codes.get(m.ref);
      this.players.set(pid, p); this.codes.set(code, pid); this.saveSoon();
    }
    if (p.roundId !== this.roundId) { p.roundId = this.roundId; p.points = START_POINTS; p.refPaid = new Set(); p.played = false; }
    c.pid = pid;
    const now = Date.now();
    ws.send(JSON.stringify({
      t: "init", pid, code: p.code, name: p.name, look: p.look, wallet: p.wallet, points: p.points,
      roundEnd: (this.roundId + 1) * this.R, now, dt: DT_MS, lock: LOCK_MS, step: this.step,
      hist: this.hist, orbs: [...this.orbs].map(([col, rows]) => ({ col, rows })),
      bets: this.bets.filter(b => b.pid === pid).map(b => ({ id: b.id, col: b.col, row: b.row, m: b.m, stake: b.stake })),
      chat: this.chat.slice(-30), top: this.board(), online: this.online(), pot: this.potEstimate(),
      payouts: this.publicPayouts(), paidTotal: this.paidTotal, live: !!this.live(), mint: this.mint()
    }));
    this.sendBoard();
  }

  tap(ws, c, p, m) {
    const now = Date.now();
    c.taps = c.taps.filter(t => now - t < 1000);
    const err = reason => ws.send(JSON.stringify({ t: "tapErr", reason, col: m.col, row: m.row }));
    if (c.taps.length >= MAX_TAPS_PER_SEC) return err("Too fast");
    const col = m.col, row = m.row, stake = m.stake;
    if (!Number.isInteger(col) || !Number.isInteger(row) || !STAKES.includes(stake)) return err("Bad tap");
    const rows = this.orbs.get(col);
    if (!rows || !rows.includes(row)) return err("No orb there");
    if (col * DT_MS < now + LOCK_MS) return err("Too late, tap further ahead");
    if (this.bets.some(b => b.pid === p.pid && b.col === col && b.row === row)) return err("Already tapped");
    if (p.points < stake) return err("Out of points. You get 1,000 again next round");
    c.taps.push(now);
    const mult = multFor((row + 0.5) * this.step, col * DT_MS + DT_MS / 2, now, this.price, this.step);
    p.points -= stake;
    if (!p.played) {
      p.played = true;
      const ref = p.ref && this.players.get(p.ref);
      if (ref && ref.roundId === this.roundId && !ref.refPaid.has(p.pid)) { ref.refPaid.add(p.pid); ref.points += REF_BONUS; this.toPlayer(ref.pid, { t: "bonus", amount: REF_BONUS, points: ref.points, from: p.name }); }
    }
    const bet = { id: crypto.randomUUID().slice(0, 8), pid: p.pid, col, row, m: mult, stake, step: this.step, roundId: this.roundId };
    this.bets.push(bet);
    ws.send(JSON.stringify({ t: "tapOk", id: bet.id, col, row, m: mult, stake, points: p.points }));
    this.saveSoon();
    this.broadcast({ t: "other", col, row, look: p.look, pid: p.pid });
  }

  saveSoon() { if (this.saveTimer) return; this.saveTimer = setTimeout(() => { this.saveTimer = null; this.save(); }, 3000); }
}
