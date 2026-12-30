import React, { useCallback, useEffect, useRef, useState } from 'react';
import axios from 'axios';
import { API_BASE_URL } from '../config';
import { useInView } from '../hooks/useInView';
import ReplayEngine, { ARR, COL, MESH, PEERS, THR, gradient, missed, ramp } from '../utils/replayEngine';

const fmtMs = (v) => (v == null ? '–' : `${Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(1)} ms`);
const f1 = (v) => (v == null ? '–' : Math.round(v * 10) / 10);
const utc = (ms) => new Date(ms).toISOString().slice(11, 23);

function Select({ label, value, onChange, options }) {
    return (
        <label className="flex items-center gap-2 text-sm text-base-content-secondary">
            {label}
            <select className="select select-bordered select-xs" value={value} onChange={(e) => onChange(e.target.value)}>
                {options.map(([v, text]) => (
                    <option key={v} value={v}>{text}</option>
                ))}
            </select>
        </label>
    );
}

function Rows({ rows }) {
    return (
        <table className="w-full text-sm tabular-nums">
            <tbody>
                {rows.map(([k, v]) => (
                    <tr key={k} className="border-b border-base-300 last:border-0">
                        <td className="py-1 pr-2 text-base-content-tertiary w-[44%]">{k}</td>
                        <td className="py-1">{v}</td>
                    </tr>
                ))}
            </tbody>
        </table>
    );
}

function nodeRows(n, full) {
    const rows = [
        ['pod', <b>{n.name}</b>],
        ['host', n.host],
        ['start', `#${n.rank} (${n.third}), ${n.start == null ? 'time not stored' : `${n.start.toFixed(1)} s`}`],
        ['mesh / peers', `${f1(n.mesh)} / ${f1(n.peers)}`],
        ['CPU throttled', n.throttle == null ? '–' : `${f1(n.throttle)}%`],
    ];
    if (full) rows.push(['PRUNEs in scrape', f1(n.prune)]);
    if (n.msg) {
        rows.push(
            n.msg.pub
                ? [`msg #${n.msg.i}`, 'publisher']
                : [`msg #${n.msg.i} latency`, <span className={n.msg.slow ? 'text-error' : ''}>{fmtMs(n.msg.lat)}</span>]
        );
    }
    return rows;
}

function Legend({ mode, hasMsg }) {
    const dot = (color, text) => (
        <span key={text} className="inline-flex items-center gap-1 mr-3">
            <span className="inline-block w-2.5 h-2.5 rounded-full" style={{ background: color }} />
            {text}
        </span>
    );
    const bar = (stops) => <span className="inline-block w-36 h-2 rounded-sm mx-2 align-middle" style={{ background: gradient(stops) }} />;
    let body;
    if (mode === 'arrival') {
        body = (
            <>
                delivery latency 0 {bar(ARR)} 250 ms {dot(COL.slow, '> 250 ms')} {dot(COL.pub, 'publisher')} {dot(COL.none, 'not yet')}
            </>
        );
    } else if (mode === 'mesh') {
        body = (
            <>
                {!hasMsg && <span className="text-base-content-tertiary mr-2">no message at the clock, showing mesh size.</span>}
                gossipsub mesh {dot(COL.meshLow, '< 4')} {dot(COL.meshMid, '4 to 5')} {dot(ramp(MESH, 8), '6 to 12')} {dot(COL.meshHigh, '> 12')}
            </>
        );
    } else if (mode === 'peers') {
        body = <>connected peers 0 {bar(PEERS)} 150+</>;
    } else {
        body = <>CPU throttled periods in the last scrape 0 {bar(THR)} 30%+</>;
    }
    return (
        <div className="text-xs text-base-content-secondary px-1 py-2 leading-6">
            {body}
            <div className="text-base-content-tertiary">
                Diamonds are bootstrap nodes, hollow nodes had not started yet, and metrics are 30 s scrapes.
                {hasMsg && ' A red ring marks a receiver over 250 ms, a white ring the publisher.'}
            </div>
        </div>
    );
}

function ReplayView({ data, onWindow }) {
    const net = useRef(null);
    const strip = useRef(null);
    const timeline = useRef(null);
    const engine = useRef(null);
    const [snap, setSnap] = useState(null);
    const [controls, setControls] = useState({ layout: 'start', color: 'arrival', speed: '1', range: 'msgs', replaySpeed: '0.05' });
    const [first, setFirst] = useState(data.first);

    useEffect(() => {
        const e = new ReplayEngine({ net: net.current, strip: strip.current, timeline: timeline.current, onChange: setSnap });
        engine.current = e;
        return () => e.destroy();
    }, []);

    useEffect(() => {
        const e = engine.current;
        Object.entries(controls).forEach(([k, v]) => { e.S[k] = ['speed', 'replaySpeed'].includes(k) ? +v : v; });
        e.setData(data);
        setFirst(data.first);
    }, [data]); // eslint-disable-line react-hooks/exhaustive-deps

    const set = (key, value) => {
        setControls((c) => ({ ...c, [key]: value }));
        engine.current.set(key, ['speed', 'replaySpeed'].includes(key) ? +value : value);
    };

    const onKey = useCallback((ev) => {
        const e = engine.current;
        if (['SELECT', 'INPUT'].includes(ev.target.tagName)) return;
        if (ev.key === ' ') { ev.preventDefault(); e.toggle(); }
        else if (ev.key === 'ArrowRight') { ev.preventDefault(); e.step(1); }
        else if (ev.key === 'ArrowLeft') { ev.preventDefault(); e.step(-1); }
        else if (ev.key === 'r') e.replayMsg();
        else if (ev.key === 'Escape') e.pin(-1);
    }, []);

    const msgs = data.msgs;
    const last = msgs[msgs.length - 1].i;
    const m = snap?.msg;
    return (
        <div tabIndex={0} onKeyDown={onKey} className="outline-none">
            <div className="flex flex-wrap items-center gap-x-5 gap-y-2 px-5 py-3 border-b border-base-300">
                <Select label="layout" value={controls.layout} onChange={(v) => set('layout', v)} options={[['start', 'start order (thirds)'], ['host', 'by host']]} />
                <Select label="colour" value={controls.color} onChange={(v) => set('color', v)} options={[['arrival', 'arrival of message'], ['mesh', 'mesh size'], ['peers', 'connected peers'], ['throttle', 'CPU throttled']]} />
                <button type="button" className="btn btn-xs btn-primary w-20" onClick={() => engine.current.toggle()}>
                    {snap?.playing ? 'pause' : 'play'}
                </button>
                <Select label="speed" value={controls.speed} onChange={(v) => set('speed', v)} options={[['30', '30×'], ['10', '10×'], ['1', '1×'], ['0.25', '0.25×'], ['0.05', '0.05×'], ['0.01', '0.01×']]} />
                <Select label="range" value={controls.range} onChange={(v) => set('range', v)} options={[['msgs', 'these messages'], ['run', 'whole run']]} />
                <span className="text-sm font-mono tabular-nums text-base-content-secondary">
                    {snap && `${utc(data.origin + snap.clock)} UTC${m ? ` · msg #${m.i} ${fmtMs(m.rel)}` : ''}`}
                </span>
            </div>
            <div className="grid grid-cols-1 lg:grid-cols-[1fr_320px]">
                <div className="min-w-0 p-3">
                    <div className="relative rounded overflow-hidden">
                        <canvas ref={net} className="block w-full cursor-pointer" style={{ height: 520 }} />
                        {snap?.tip && (
                            <div
                                className="absolute pointer-events-none bg-base-100 border border-base-300 rounded px-2 py-1 shadow z-10 w-64"
                                style={{ left: Math.min(snap.tip.x + 14, snap.tip.w - 262), top: Math.min(snap.tip.y + 14, snap.tip.h - 190) }}
                            >
                                <Rows rows={nodeRows(snap.tip.node, false)} />
                            </div>
                        )}
                    </div>
                    {snap && <Legend mode={snap.mode} hasMsg={!!m} />}
                    <canvas ref={timeline} className="block w-full rounded cursor-pointer touch-none" style={{ height: 58 }} />
                </div>
                <aside className="border-t lg:border-t-0 lg:border-l border-base-300 p-4 space-y-4 text-sm">
                    <section>
                        <h4 className="font-mono text-xs uppercase tracking-widest text-base-content-tertiary mb-1">At the clock</h4>
                        {snap && (
                            <Rows
                                rows={[
                                    ['pods started', `${snap.health.up} / ${snap.health.N}`],
                                    ['mesh < 4 (of sampled)', snap.health.seen ? <span className={snap.health.low ? 'text-error' : ''}>{snap.health.low} / {snap.health.seen}</span> : '–'],
                                    ['peers median (min to max)', snap.health.peers[0] == null ? '–' : `${snap.health.peers[0]} (${snap.health.peers[1]} to ${snap.health.peers[2]})`],
                                    ['CPU throttled median / p90', snap.health.throttle[0] == null ? '–' : `${snap.health.throttle[0].toFixed(1)}% / ${snap.health.throttle[1].toFixed(1)}%`],
                                ]}
                            />
                        )}
                    </section>
                    <section>
                        <h4 className="font-mono text-xs uppercase tracking-widest text-base-content-tertiary mb-1">Messages</h4>
                        <canvas ref={strip} className="block w-full cursor-pointer rounded" style={{ height: 64 }} />
                        <div className="text-xs text-base-content-tertiary min-h-5 mt-1">
                            {snap?.stripHover
                                ? `msg #${snap.stripHover.i} · ${snap.stripHover.publisherName} · max ${fmtMs(snap.stripHover.max)} · ${snap.stripHover.slow} over 250 ms${snap.stripHover.missed > 0 ? ` · not logged by ${snap.stripHover.missed} nodes` : ''}`
                                : 'Bar height is the slowest delivery, red bars have receivers over 250 ms, amber bars have nodes with no delivery in the logs.'}
                        </div>
                        <div className="flex flex-wrap items-center gap-1 mt-1">
                            <button type="button" className="btn btn-xs" onClick={() => engine.current.step(-1)} aria-label="previous message">◀</button>
                            <select
                                className="select select-bordered select-xs"
                                value={snap && !snap.follow ? String(snap.sel) : 'f'}
                                onChange={(e) => (e.target.value === 'f' ? engine.current.follow() : engine.current.selectMsg(+e.target.value))}
                            >
                                <option value="f">follow clock</option>
                                {msgs.map((msg, i) => (
                                    <option key={msg.i} value={i}>msg #{msg.i}{msg.slow ? ` · ${msg.slow} slow` : ''}{missed(data.nodes, msg) > 0 ? ` · ${missed(data.nodes, msg)} not logged` : ''}</option>
                                ))}
                            </select>
                            <button type="button" className="btn btn-xs" onClick={() => engine.current.step(1)} aria-label="next message">▶</button>
                            <button type="button" className="btn btn-xs" onClick={() => engine.current.replayMsg()}>replay msg</button>
                            <select className="select select-bordered select-xs" value={controls.replaySpeed} onChange={(e) => set('replaySpeed', e.target.value)} aria-label="replay speed">
                                {['0.1', '0.05', '0.02', '0.01'].map((v) => <option key={v} value={v}>{v}×</option>)}
                            </select>
                        </div>
                    </section>
                    <section>
                        {m ? (
                            <>
                                <Rows
                                    rows={[
                                        [`msg #${m.i}`, `${utc(data.origin + m.t0)} UTC`],
                                        ['publisher', <button type="button" className="link link-primary" onClick={() => engine.current.pin(m.publisher.p)}>{m.publisher.name}</button>],
                                        ['deliveries logged', <><span className={m.missed > 0 ? 'text-warning' : ''}>{m.n} of {m.n + m.missed} nodes</span> · max {fmtMs(m.max)} · <span className={m.slow.length ? 'text-error' : ''}>{m.slow.length} over 250 ms</span></>],
                                        ['clock in msg', fmtMs(m.rel)],
                                    ]}
                                />
                                <input
                                    type="range"
                                    className="range range-xs range-primary mt-2"
                                    min={-5}
                                    max={(m.end + 20).toFixed(1)}
                                    step={0.1}
                                    value={Math.max(-5, Math.min(m.end + 20, m.rel)).toFixed(1)}
                                    onChange={(e) => engine.current.setInMsg(+e.target.value)}
                                    aria-label="clock within the message"
                                />
                                {m.slow.length > 0 && (
                                    <table className="w-full text-sm tabular-nums mt-2">
                                        <thead>
                                            <tr className="text-base-content-tertiary text-left"><th className="font-normal">node</th><th className="font-normal">latency</th><th className="font-normal">host</th><th className="font-normal">start</th></tr>
                                        </thead>
                                        <tbody>
                                            {m.slow.slice(0, 30).map((n) => (
                                                <tr key={n.p} className="cursor-pointer hover:bg-base-300" onClick={() => engine.current.pin(n.p)}>
                                                    <td>{n.name}</td><td className="text-error">{n.msg.lat.toFixed(0)}</td><td>{n.host}</td><td>{n.third}</td>
                                                </tr>
                                            ))}
                                        </tbody>
                                    </table>
                                )}
                            </>
                        ) : (
                            <p className="text-base-content-tertiary">No message at the clock. Pick one, or move the clock onto a publish.</p>
                        )}
                    </section>
                    <section>
                        <h4 className="font-mono text-xs uppercase tracking-widest text-base-content-tertiary mb-1">
                            {snap?.pinned ? 'Node (pinned, click it again to unpin)' : 'Node'}
                        </h4>
                        {snap?.focus ? <Rows rows={nodeRows(snap.focus, true)} /> : <p className="text-base-content-tertiary">Hover a node, click to pin it.</p>}
                    </section>
                    <section className="pt-2 border-t border-base-300">
                        <div className="flex flex-wrap items-center gap-2">
                            <span className="text-base-content-secondary">window with message #</span>
                            <input
                                type="number"
                                min={0}
                                max={data.total - 1}
                                value={first}
                                onChange={(e) => setFirst(+e.target.value || 0)}
                                className="input input-bordered input-xs w-20"
                                aria-label="a message of the window to load"
                            />
                            <button type="button" className="btn btn-xs btn-neutral" onClick={() => onWindow(Math.max(0, Math.min(data.total - 1, first)))}>load</button>
                        </div>
                        <p className="text-xs text-base-content-tertiary mt-1">
                            Showing #{msgs[0].i} to #{last} of {data.total} messages. Latency is the receiver's log time minus the publisher's timestamp in the message.
                            Start order is pod start time.
                        </p>
                    </section>
                </aside>
            </div>
        </div>
    );
}

// Replays deliveries of one window of messages, from GET /experiments/{id}/replay.
function ReplaySection({ experimentId }) {
    const [ref, inView] = useInView();
    const [request, setRequest] = useState({ first: 0 });
    const [data, setData] = useState(null);
    const [error, setError] = useState(null);

    useEffect(() => {
        if (!inView) return undefined;
        let cancelled = false;
        axios
            .get(`${API_BASE_URL}/experiments/${experimentId}/replay`, { params: { first: request.first } })
            .then((res) => { if (!cancelled) { setData(res.data); setError(null); } })
            .catch((err) => { if (!cancelled) setError(err.response?.data?.detail || err.message); });
        return () => { cancelled = true; };
    }, [inView, experimentId, request]);

    return (
        <div ref={ref} className="card bg-base-200 border border-base-100 overflow-hidden">
            <div className="bg-base-100 px-5 py-4 border-b border-base-300 flex flex-wrap items-center justify-between gap-3">
                <h3 className="font-mono text-sm uppercase tracking-widest">Message replay</h3>
                <span className="text-sm text-base-content-secondary">space plays, arrow keys step through messages, r replays one</span>
            </div>
            {error && (
                <div className="alert alert-error text-error-content text-sm m-5 flex items-center justify-between">
                    <span>Error: {error}</span>
                    <button type="button" className="btn btn-xs" onClick={() => setRequest({ ...request })}>retry</button>
                </div>
            )}
            {data ? (
                <ReplayView data={data} onWindow={(first) => setRequest({ first })} />
            ) : (
                !error && <div className="animate-pulse m-5 rounded bg-base-300/60" style={{ height: 520 }} />
            )}
        </div>
    );
}

export default ReplaySection;
