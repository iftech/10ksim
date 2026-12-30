// Canvas part of the message replay, ported from the local viewer's delivery mode.

const TW = 450;
const STALE_S = 90;
const SLOW_RING = '#ff3b3b';
export const COL = { none: '#2b332f', unstarted: '#161d1a', pub: '#ffffff', slow: '#ff3b3b', missed: '#f59e0b', meshLow: '#ef4444', meshMid: '#f59e0b', meshHigh: '#60a5fa' };

const hex = (h) => [1, 3, 5].map((i) => parseInt(h.slice(i, i + 2), 16));
const mk = (stops) => stops.map(([v, h]) => [v, hex(h)]);
export const ARR = mk([[0, '#22d3ee'], [15, '#a3e635'], [50, '#facc15'], [120, '#fb923c'], [250, '#f97316']]);
export const MESH = mk([[6, '#86efac'], [12, '#15803d']]);
export const PEERS = mk([[0, '#1e293b'], [30, '#1d4ed8'], [80, '#38bdf8'], [150, '#e0f2fe']]);
export const THR = mk([[0, '#334155'], [5, '#a16207'], [15, '#f97316'], [30, '#ff4d4d']]);
const lg = (x) => Math.log1p(x);

export function ramp(stops, v, f = (x) => x) {
    const fv = f(Math.max(v, stops[0][0]));
    for (let i = 1; i < stops.length; i++) {
        const a = f(stops[i - 1][0]);
        const b = f(stops[i][0]);
        if (fv <= b || i === stops.length - 1) {
            const t = Math.max(0, Math.min(1, (fv - a) / (b - a || 1)));
            const c0 = stops[i - 1][1];
            const c1 = stops[i][1];
            return `rgb(${c0.map((c, j) => Math.round(c + (c1[j] - c) * t)).join(',')})`;
        }
    }
    return 'rgb(0,0,0)';
}

export const gradient = (stops) => `linear-gradient(90deg,${stops.map(([, c]) => `rgb(${c.join(',')})`).join(',')})`;

function valAt(s, tMs) {
    if (!s) return null;
    const t = tMs / 1000;
    const ts = s[0];
    if (!ts.length || t < ts[0]) return null;
    let lo = 0;
    let hi = ts.length - 1;
    while (lo < hi) {
        const mid = (lo + hi + 1) >> 1;
        if (ts[mid] <= t) lo = mid;
        else hi = mid - 1;
    }
    return t - ts[lo] > STALE_S ? null : s[1][lo];
}

// Nodes with no delivery of the message in the logs, of every node but bootstrap and its publisher.
export function missed(nodes, m) {
    const relays = nodes.boot.filter((b) => !b).length;
    return relays - (m.pub >= 0 && !nodes.boot[m.pub] ? 1 : 0) - m.n;
}

function gridPlace(list, x0, y0, w, h, tgt) {
    const n = list.length;
    let best = 1;
    let cell = 0;
    for (let cols = 1; cols <= n; cols++) {
        const c = Math.min(w / cols, h / Math.ceil(n / cols));
        if (c > cell) {
            cell = c;
            best = cols;
        }
    }
    const rows = Math.ceil(n / best);
    const ox = x0 + (w - best * cell) / 2;
    const oy = y0 + (h - rows * cell) / 2;
    list.forEach((p, i) => {
        tgt.x[p] = ox + ((i % best) + 0.5) * cell;
        tgt.y[p] = oy + (Math.floor(i / best) + 0.5) * cell;
    });
    return cell;
}

function sizeCanvas(c) {
    const dpr = window.devicePixelRatio || 1;
    const w = c.clientWidth;
    const h = c.clientHeight;
    if (c.width !== Math.round(w * dpr) || c.height !== Math.round(h * dpr)) {
        c.width = Math.round(w * dpr);
        c.height = Math.round(h * dpr);
    }
    const g = c.getContext('2d');
    g.setTransform(dpr, 0, 0, dpr, 0, 0);
    g.clearRect(0, 0, w, h);
    return [g, w, h];
}

export default class ReplayEngine {
    constructor({ net, strip, timeline, onChange }) {
        Object.assign(this, { net, strip, timeline, onChange });
        this.S = { clock: 0, playing: false, replay: false, stopAt: null, range: 'msgs', sel: -1, follow: true, layout: 'start', color: 'arrival', pinned: -1, hover: -1, speed: 1, replaySpeed: 0.05 };
        this.P = { x: new Float32Array(0), y: new Float32Array(0) };
        this.D = null;
        this.raf = 0;
        this.lastFrame = 0;
        this.lastPanel = 0;
        this.listeners = [];
        this.on(net, 'mousemove', (e) => this.onMove(e));
        this.on(net, 'mouseleave', () => { this.S.hover = -1; this.tip = null; this.kick(true); });
        this.on(net, 'click', (e) => {
            const p = this.nodeAt(e);
            this.S.pinned = p === this.S.pinned ? -1 : p;
            this.kick(true);
        });
        this.on(timeline, 'pointerdown', (e) => { this.scrub(e); timeline.setPointerCapture(e.pointerId); });
        this.on(timeline, 'pointermove', (e) => { if (e.buttons) this.scrub(e); });
        this.on(strip, 'click', (e) => { this.pause(); this.selectMsg(this.stripIdx(e)); });
        this.on(strip, 'mousemove', (e) => { this.stripHover = this.msgs[this.stripIdx(e)] || null; this.kick(true); });
        this.on(strip, 'mouseleave', () => { this.stripHover = null; this.kick(true); });
        this.resize = new ResizeObserver(() => { if (this.D) { this.computeLayout(false); this.kick(true); } });
        this.resize.observe(net);
    }

    on(target, name, fn) {
        target.addEventListener(name, fn);
        this.listeners.push([target, name, fn]);
    }

    destroy() {
        this.listeners.forEach(([t, n, f]) => t.removeEventListener(n, f));
        this.resize.disconnect();
        cancelAnimationFrame(this.raf);
    }

    setData(d) {
        const N = d.nodes.name.length;
        Object.assign(this, { D: d, N, msgs: d.msgs, nodes: d.nodes });
        this.isBoot = d.nodes.boot;
        const at = (p) => d.nodes.start[p] ?? Infinity;
        this.order = [...Array(N).keys()].sort((a, b) => (at(a) === at(b) ? 0 : at(a) - at(b)));
        this.startRank = new Int32Array(N);
        this.order.forEach((p, i) => { this.startRank[p] = i; });
        const relays = this.order.filter((p) => !this.isBoot[p]);
        this.third = new Int8Array(N);
        relays.forEach((p, i) => { this.third[p] = Math.floor((3 * i) / relays.length); });
        this.hosts = [...new Set(d.nodes.host)].sort();
        Object.assign(this.S, { follow: true, sel: -1, pinned: -1, hover: -1, playing: false });
        this.S.clock = this.msgs[0].t0 + this.msgEnd(this.msgs[0]);
        this.buildTimeline();
        this.computeLayout(false);
        this.kick(true);
    }

    set(key, value) {
        this.S[key] = value;
        if (key === 'layout') this.computeLayout(true);
        if (key === 'range') {
            const [r0, r1] = this.range();
            this.S.clock = Math.max(r0, Math.min(r1, this.S.clock));
            this.buildTimeline();
        }
        this.kick(true);
    }

    // ---------- data helpers ----------
    metric(name, p, t = this.S.clock) { return valAt(this.D.metrics[name]?.[p], t); }
    msgEnd(m) { return (m._end ??= Math.max(5, ...m.lat.filter((v) => v != null)) + 5); }
    curMsgIdx() {
        if (!this.S.follow) return this.S.sel;
        let k = -1;
        for (let i = 0; i < this.msgs.length; i++) {
            if (this.msgs[i].t0 - 2 <= this.S.clock) k = i;
            else break;
        }
        return k >= 0 && this.S.clock - this.msgs[k].t0 < Math.max(1100, this.msgEnd(this.msgs[k]) + 1) ? k : -1;
    }
    curMsg() { const k = this.curMsgIdx(); return k >= 0 ? this.msgs[k] : null; }
    thirdName(p) { return this.isBoot[p] ? 'bootstrap' : ['early', 'mid', 'late'][this.third[p]]; }
    started(p) { const s = this.nodes.start[p]; return s == null || this.S.clock / 1000 >= s; }
    isSlow(m, p) { return m.lat[p] != null && m.lat[p] > this.D.slowMs; }
    range() {
        const { D, msgs } = this;
        return this.S.range === 'run' ? D.span : [D.window[0], Math.max(D.window[1], msgs[msgs.length - 1].t0 + 1500)];
    }

    // ---------- layout ----------
    layoutStart(tgt, W, H) {
        const { order, nodes } = this;
        const pad = 14;
        const lab = 18;
        const bandH = (H - 2 * pad - 3 * lab) / 3;
        const cells = [];
        for (let b = 0; b < 3; b++) {
            const chunk = order.filter((p) => (this.isBoot[p] ? 0 : this.third[p]) === b);
            if (!chunk.length) continue;
            const y0 = pad + b * (bandH + lab) + lab;
            cells.push(gridPlace(chunk, pad, y0, W - 2 * pad, bandH, tgt));
            const known = chunk.map((p) => nodes.start[p]).filter((v) => v != null);
            const span = known.length ? `(${known[0].toFixed(0)} to ${known[known.length - 1].toFixed(0)} s from the first message shown)` : '(start times not stored)';
            this.labels.push({ x: pad, y: y0 - 5, text: `${['early', 'mid', 'late'][b]} third by pod start ${span}` });
        }
        this.nodeR = Math.max(1.6, Math.min(9, ...cells.map((c) => c * 0.3)));
    }

    layoutHost(tgt, W, H) {
        const pad = 14;
        const gap = 14;
        const lab = 18;
        const bw = (W - 2 * pad - (this.hosts.length - 1) * gap) / this.hosts.length;
        const cells = this.hosts.map((h, i) => {
            const list = this.order.filter((p) => this.nodes.host[p] === h);
            const x0 = pad + i * (bw + gap);
            this.labels.push({ x: x0, y: pad + 10, text: `${h.split('.')[0]} · ${list.length}` });
            return gridPlace(list, x0, pad + lab, bw, H - 2 * pad - lab, tgt);
        });
        this.nodeR = Math.max(1.6, Math.min(9, ...cells.map((c) => c * 0.3)));
    }

    computeLayout(animate) {
        const W = this.net.clientWidth;
        const H = this.net.clientHeight;
        const tgt = { x: new Float32Array(this.N), y: new Float32Array(this.N) };
        this.labels = [];
        if (this.S.layout === 'host') this.layoutHost(tgt, W, H);
        else this.layoutStart(tgt, W, H);
        if (animate && this.P.x.length === this.N) {
            this.from = { x: this.P.x.slice(), y: this.P.y.slice() };
            this.to = tgt;
            this.tw0 = performance.now();
        } else {
            this.P = tgt;
            this.from = null;
            this.to = null;
        }
    }

    // ---------- drawing ----------
    nodeState(p, m, rel) {
        if (!m) return 'none';
        if (p === m.pub) return 'pub';
        return m.lat[p] != null && m.lat[p] <= rel ? 'got' : 'none';
    }

    colorMode(m) { return this.S.color === 'arrival' && !m ? 'mesh' : this.S.color; }

    fillFor(p, m, st) {
        if (!this.started(p)) return COL.unstarted;
        const mode = this.colorMode(m);
        if (mode === 'arrival') {
            if (st === 'pub') return COL.pub;
            if (st !== 'got') return COL.none;
            return this.isSlow(m, p) ? COL.slow : ramp(ARR, m.lat[p], lg);
        }
        const v = this.metric(mode, p);
        if (v == null) return COL.none;
        if (mode === 'mesh') return v < 4 ? COL.meshLow : v < 6 ? COL.meshMid : v <= 12 ? ramp(MESH, v) : COL.meshHigh;
        return mode === 'peers' ? ramp(PEERS, v) : ramp(THR, v);
    }

    draw() {
        const [ctx, W, H] = sizeCanvas(this.net);
        if (!this.D) return;
        const { P, N, S } = this;
        if (this.from) {
            const t = Math.min(1, (performance.now() - this.tw0) / TW);
            const e = t < 0.5 ? 2 * t * t : 1 - (-2 * t + 2) ** 2 / 2;
            for (let p = 0; p < N; p++) {
                P.x[p] = this.from.x[p] + (this.to.x[p] - this.from.x[p]) * e;
                P.y[p] = this.from.y[p] + (this.to.y[p] - this.from.y[p]) * e;
            }
            if (t >= 1) { this.P = this.to; this.from = null; this.to = null; }
        }
        const m = this.curMsg();
        const rel = m ? S.clock - m.t0 : null;
        const r = this.nodeR;
        ctx.fillStyle = '#0d1210';
        ctx.fillRect(0, 0, W, H);
        ctx.font = '11px "DM Sans", -apple-system, sans-serif';
        ctx.fillStyle = '#8b958f';
        this.labels.forEach((l) => ctx.fillText(l.text, l.x, l.y));
        const states = new Array(N);
        for (let p = 0; p < N; p++) {
            const st = this.nodeState(p, m, rel);
            states[p] = st;
            const x = this.P.x[p];
            const y = this.P.y[p];
            const dim = m && S.color === 'arrival' && st === 'none';
            const rr = st === 'pub' ? r * 1.9 + 1.5 : dim ? r * 0.72 : r;
            ctx.fillStyle = this.fillFor(p, m, st);
            ctx.beginPath();
            if (this.isBoot[p]) {
                const k = rr * 1.5;
                ctx.moveTo(x, y - k); ctx.lineTo(x + k, y); ctx.lineTo(x, y + k); ctx.lineTo(x - k, y); ctx.closePath();
            } else ctx.arc(x, y, rr, 0, 2 * Math.PI);
            if (!this.started(p)) { ctx.strokeStyle = '#3a4540'; ctx.lineWidth = 1; ctx.stroke(); } else ctx.fill();
            if (this.isBoot[p]) { ctx.strokeStyle = '#c9d4cf'; ctx.lineWidth = 1; ctx.stroke(); }
        }
        if (m) {
            for (let p = 0; p < N; p++) {
                if (states[p] === 'got' && this.isSlow(m, p)) {
                    ctx.beginPath(); ctx.arc(this.P.x[p], this.P.y[p], r + 3, 0, 2 * Math.PI);
                    ctx.strokeStyle = SLOW_RING; ctx.lineWidth = 1.6; ctx.stroke();
                }
            }
            ctx.beginPath(); ctx.arc(this.P.x[m.pub], this.P.y[m.pub], r * 1.9 + 4, 0, 2 * Math.PI);
            ctx.strokeStyle = '#ffffff'; ctx.lineWidth = 1.5; ctx.stroke();
        }
        [[S.hover, '#ffffffaa', 1], [S.pinned, '#ffffff', 2]].forEach(([p, c, w]) => {
            if (p < 0) return;
            ctx.beginPath(); ctx.arc(this.P.x[p], this.P.y[p], r + 6, 0, 2 * Math.PI);
            ctx.strokeStyle = c; ctx.lineWidth = w; ctx.stroke();
        });
    }

    drawStrip() {
        const [g, w, h] = sizeCanvas(this.strip);
        const { msgs } = this;
        const bw = w / msgs.length;
        const maxL = Math.max(...msgs.map((m) => m.max || 0), this.D.slowMs);
        const maxSlow = Math.max(1, ...msgs.map((m) => m.slow));
        const k = this.curMsgIdx();
        msgs.forEach((m, i) => {
            const short = missed(this.nodes, m) > 0;
            const bh = Math.max(short ? 8 : 2, (h - 4) * Math.sqrt((m.max || 0) / maxL));
            g.fillStyle = m.slow ? `rgba(255,59,59,${0.45 + (0.55 * m.slow) / maxSlow})` : short ? COL.missed : '#55615b';
            g.fillRect(i * bw + 0.5, h - bh, Math.max(1, bw - 1.5), bh);
            if (i === k) { g.strokeStyle = '#7cc4ff'; g.lineWidth = 2; g.strokeRect(i * bw, 1, bw - 0.5, h - 2); }
        });
        g.strokeStyle = '#ff3b3b66';
        g.setLineDash([3, 3]);
        const y = h - (h - 4) * Math.sqrt(this.D.slowMs / maxL);
        g.beginPath(); g.moveTo(0, y); g.lineTo(w, y); g.stroke();
        g.setLineDash([]);
    }

    buildTimeline() {
        const [r0, r1] = this.range();
        const n = 400;
        const low = new Array(n).fill(0);
        const mesh = this.D.metrics.mesh || [];
        for (let i = 0; i < n; i++) {
            const t = r0 + ((r1 - r0) * i) / (n - 1);
            for (let p = 0; p < this.N; p++) {
                const v = valAt(mesh[p], t);
                if (v != null && v < 4) low[i]++;
            }
        }
        this.tl = { r0, r1, low, maxLow: Math.max(4, ...low) };
    }

    drawTimeline() {
        const [g, w, h] = sizeCanvas(this.timeline);
        const { r0, r1, low, maxLow } = this.tl;
        const X = (t) => ((t - r0) / (r1 - r0)) * w;
        g.fillStyle = '#0d1210';
        g.fillRect(0, 0, w, h);
        const span = (r1 - r0) / 1000;
        const step = [1, 2, 5, 10, 15, 30, 60, 120, 300].find((s) => span / s <= 14) || 600;
        g.font = '10px "DM Sans", -apple-system, sans-serif';
        g.fillStyle = '#7d8882';
        g.strokeStyle = '#ffffff12';
        for (let s = Math.ceil(r0 / 1000 / step) * step; s <= r1 / 1000; s += step) {
            const x = X(s * 1000);
            g.beginPath(); g.moveTo(x, 0); g.lineTo(x, h); g.stroke();
            g.fillText(`${s > 0 ? '+' : ''}${s} s`, x + 2, h - 2);
        }
        g.beginPath();
        low.forEach((v, i) => {
            const x = (i / (low.length - 1)) * w;
            const y = h - 12 - ((h - 22) * v) / maxLow;
            if (i) g.lineTo(x, y); else g.moveTo(x, y);
        });
        g.strokeStyle = '#f59e0b'; g.lineWidth = 1.2; g.stroke();
        g.fillStyle = '#f59e0b';
        g.fillText(`nodes with mesh < 4 (max ${maxLow})`, 4, 10);
        const names = { nodes_deploy: 'node rollout', nodes_ready: 'nodes ready', start_messages: 'publishing starts', publisher_messages_finished: 'publishing done' };
        g.setLineDash([2, 3]);
        g.strokeStyle = '#7d8882';
        let lastX = -1e9;
        let row = 0;
        Object.entries(this.D.marks).sort((a, b) => a[1] - b[1]).forEach(([k, t]) => {
            if (t < r0 || t > r1) return;
            const x = X(t);
            row = x - lastX < 90 ? row + 1 : 0;
            lastX = x;
            g.beginPath(); g.moveTo(x, 12); g.lineTo(x, h - 12); g.stroke();
            g.fillStyle = '#7d8882';
            g.fillText(names[k] || k, x + 2, 21 + 10 * row);
        });
        g.setLineDash([]);
        const k = this.curMsgIdx();
        const maxSlow = Math.max(1, ...this.msgs.map((m) => m.slow));
        this.msgs.forEach((m, i) => {
            const th = m.slow ? 8 + (22 * m.slow) / maxSlow : 6;
            g.fillStyle = i === k ? '#ffffff' : m.slow ? '#ff3b3b' : missed(this.nodes, m) > 0 ? COL.missed : '#5b6660';
            g.fillRect(X(m.t0) - 0.75, h - 12 - th, 1.5, th);
        });
        g.fillStyle = '#7cc4ff';
        g.fillRect(X(this.S.clock) - 1, 0, 2, h);
    }

    // ---------- control ----------
    kick(panelsNow) {
        if (panelsNow) this.lastPanel = 0;
        if (!this.raf) this.raf = requestAnimationFrame((now) => this.frame(now));
    }

    frame(now) {
        this.raf = 0;
        if (!this.D) return;
        const { S } = this;
        if (S.playing) {
            const dt = Math.min(100, now - (this.lastFrame || now));
            S.clock += dt * (S.replay ? S.replaySpeed : S.speed);
            const [, r1] = this.range();
            if (S.stopAt != null && S.clock >= S.stopAt) { S.clock = S.stopAt; this.pause(); }
            else if (S.clock >= r1) { S.clock = r1; this.pause(); }
        }
        this.lastFrame = now;
        this.draw();
        this.drawTimeline();
        if (now - this.lastPanel > 120) {
            this.drawStrip();
            this.onChange(this.snapshot());
            this.lastPanel = now;
        }
        if (S.playing || this.from) this.raf = requestAnimationFrame((t) => this.frame(t));
    }

    play(replay) {
        const { S } = this;
        S.playing = true;
        S.replay = !!replay;
        this.lastFrame = 0;
        if (!replay) {
            S.follow = true;
            S.stopAt = null;
            const [r0, r1] = this.range();
            if (S.clock >= r1 - 1) S.clock = r0;
        }
        this.kick(true);
    }

    pause() {
        Object.assign(this.S, { playing: false, replay: false, stopAt: null });
        this.kick(true);
    }

    toggle() { if (this.S.playing) this.pause(); else this.play(false); }

    selectMsg(k, keepClock) {
        const i = Math.max(0, Math.min(this.msgs.length - 1, k));
        Object.assign(this.S, { follow: false, sel: i });
        if (!keepClock) this.S.clock = this.msgs[i].t0 + this.msgEnd(this.msgs[i]);
        this.kick(true);
    }

    follow() { this.S.follow = true; this.kick(true); }
    step(d) {
        this.pause();
        let k = this.curMsgIdx();
        if (k < 0) {
            const after = this.msgs.findIndex((m) => m.t0 > this.S.clock);
            const next = after < 0 ? this.msgs.length : after;
            k = d > 0 ? next - 1 : next;
        }
        this.selectMsg(k + d);
    }

    replayMsg() {
        const k = Math.max(0, this.curMsgIdx());
        this.selectMsg(k, true);
        this.S.clock = this.msgs[k].t0 - 2;
        this.S.stopAt = this.msgs[k].t0 + this.msgEnd(this.msgs[k]) + 10;
        this.play(true);
    }

    setInMsg(rel) {
        const m = this.curMsg();
        if (!m) return;
        this.pause();
        Object.assign(this.S, { clock: m.t0 + rel, follow: false, sel: this.msgs.indexOf(m) });
        this.kick(true);
    }

    pin(p) { this.S.pinned = p; this.kick(true); }

    nodeAt(e) {
        const b = this.net.getBoundingClientRect();
        const x = e.clientX - b.left;
        const y = e.clientY - b.top;
        let best = -1;
        let bd = Math.max(7, this.nodeR + 4) ** 2;
        for (let p = 0; p < this.N; p++) {
            const d = (this.P.x[p] - x) ** 2 + (this.P.y[p] - y) ** 2;
            if (d < bd) { bd = d; best = p; }
        }
        return best;
    }

    onMove(e) {
        if (!this.D) return;
        const p = this.nodeAt(e);
        const b = this.net.getBoundingClientRect();
        this.tip = p >= 0 ? { p, x: e.clientX - b.left, y: e.clientY - b.top, w: b.width, h: b.height } : null;
        this.S.hover = p;
        this.kick(true);
    }

    scrub(e) {
        const b = this.timeline.getBoundingClientRect();
        const [r0, r1] = this.range();
        this.S.clock = r0 + Math.max(0, Math.min(1, (e.clientX - b.left) / b.width)) * (r1 - r0);
        this.S.follow = true;
        if (this.S.replay) this.pause();
        this.kick(true);
    }

    stripIdx(e) {
        const b = this.strip.getBoundingClientRect();
        return Math.floor(((e.clientX - b.left) / b.width) * this.msgs.length);
    }

    node(p) {
        const m = this.curMsg();
        return {
            p,
            name: this.nodes.name[p],
            host: this.nodes.host[p].split('.')[0],
            rank: this.startRank[p] + 1,
            third: this.thirdName(p),
            start: this.nodes.start[p],
            mesh: this.metric('mesh', p),
            peers: this.metric('peers', p),
            throttle: this.metric('throttle', p),
            prune: this.metric('prune', p),
            msg: m && { i: m.i, pub: p === m.pub, lat: m.lat[p], slow: this.isSlow(m, p) },
        };
    }

    health() {
        let low = 0;
        let seen = 0;
        let up = 0;
        const peers = [];
        const thr = [];
        for (let p = 0; p < this.N; p++) {
            if (this.started(p)) up++;
            const v = this.metric('mesh', p);
            if (v != null) { seen++; if (v < 4) low++; }
            const q = this.metric('peers', p);
            if (q != null && !this.isBoot[p]) peers.push(q);
            const t = this.metric('throttle', p);
            if (t != null) thr.push(t);
        }
        peers.sort((a, b) => a - b);
        thr.sort((a, b) => a - b);
        const at = (a, q) => (a.length ? a[Math.min(a.length - 1, Math.floor(a.length * q))] : null);
        return { up, N: this.N, low, seen, peers: [at(peers, 0.5), peers[0], peers[peers.length - 1]], throttle: [at(thr, 0.5), at(thr, 0.9)] };
    }

    snapshot() {
        const m = this.curMsg();
        const { S } = this;
        const focus = S.pinned >= 0 ? S.pinned : S.hover;
        const slow = m ? [...Array(this.N).keys()].filter((p) => this.isSlow(m, p)).sort((a, b) => m.lat[b] - m.lat[a]) : [];
        return {
            playing: S.playing,
            clock: S.clock,
            follow: S.follow,
            sel: S.sel,
            k: this.curMsgIdx(),
            msg: m && { ...m, rel: S.clock - m.t0, end: this.msgEnd(m), missed: missed(this.nodes, m), publisher: this.node(m.pub), slow: slow.map((p) => this.node(p)) },
            mode: this.colorMode(m),
            health: this.health(),
            focus: focus >= 0 ? this.node(focus) : null,
            pinned: S.pinned >= 0,
            tip: this.tip && { ...this.tip, node: this.node(this.tip.p) },
            stripHover: this.stripHover && { ...this.stripHover, missed: missed(this.nodes, this.stripHover), publisherName: this.nodes.name[this.stripHover.pub] },
        };
    }
}
