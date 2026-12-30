import React from 'react';

const num = (v) => Number(v).toLocaleString('en-US');
const utcTime = (iso) => iso.slice(11, 19);

function Stat({ label, value, sub, children }) {
    return (
        <div className="bg-base-100 rounded-box px-5 py-4 border border-base-300">
            <div className="font-mono text-xs uppercase tracking-widest text-base-content-tertiary mb-2">{label}</div>
            <div className="text-2xl font-bold tracking-tight">{value}</div>
            {sub && <div className="text-sm text-base-content-secondary mt-1">{sub}</div>}
            {children}
        </div>
    );
}

function commitUrl(code) {
    const match = code?.repo?.match(/github\.com[:/](.+?)(\.git)?$/);
    return match && code.commit ? `https://github.com/${match[1]}/commit/${code.commit}` : null;
}

function LinkButton({ href, children }) {
    return (
        <a href={href} target="_blank" rel="noopener noreferrer" className="btn btn-xs btn-neutral">
            {children}
        </a>
    );
}

function DeliveryStat({ delivery }) {
    const share = delivery.expected ? (100 * delivery.from_logs) / delivery.expected : null;
    const confirmed = delivery.verdict === 'confirmed';
    return (
        <Stat
            label="Delivery"
            value={share == null ? num(delivery.from_logs) : `${Number.isInteger(share) ? share : share.toFixed(2)}%`}
            sub={`${num(delivery.from_logs)} of ${num(delivery.expected)} deliveries in the logs`}
        >
            <div className="mt-3 flex flex-wrap items-center gap-2 text-sm">
                <span className={`badge badge-sm ${confirmed ? 'badge-success' : 'badge-warning'}`}>{delivery.verdict}</span>
                <span className="text-base-content-secondary">
                    counters: {delivery.from_counters == null ? 'not read' : num(delivery.from_counters)}
                </span>
            </div>
        </Stat>
    );
}

function LatencyStat({ latency }) {
    return (
        <Stat label="Latency" value={`${num(latency.p50)} ms`} sub="median delivery latency">
            <div className="mt-3 grid grid-cols-3 gap-2 text-sm font-mono">
                {['p95', 'p99', 'max'].map((key) => (
                    <div key={key}>
                        <div className="text-base-content-tertiary text-xs uppercase">{key}</div>
                        <div>{num(latency[key])} ms</div>
                    </div>
                ))}
            </div>
        </Stat>
    );
}

function networkText(params) {
    const parts = [
        params.network_delay && `${params.network_delay} ms`,
        params.network_bandwidth_mbit && `${params.network_bandwidth_mbit} Mbit/s`,
        params.network_loss_pct && `${params.network_loss_pct}% loss`,
    ].filter(Boolean);
    return parts.length ? parts.join(', ') : null;
}

// The run's result as 10ksim's post-run analysis computed it (metadata.summary).
function RunSummary({ metadata }) {
    const summary = metadata?.summary || {};
    const params = metadata?.params || {};
    const stable = metadata?.results?.stable || {};
    const events = metadata?.events || [];
    const sent = events.find((e) => e.event === 'publish_summary');
    const rate = events.find((e) => e.event === 'publish_rate');
    const url = commitUrl(metadata?.code);

    const settings = [
        ['muxer', params.muxer],
        ['message size', params.message_size_bytes != null && `${num(params.message_size_bytes)} B`],
        ['network', networkText(params)],
        ['max connections', params.max_connections],
    ].filter(([, value]) => value != null && value !== false);

    return (
        <div className="card bg-base-200 border border-base-100 overflow-hidden">
            <div className="bg-base-100 px-5 py-4 border-b border-base-300 flex flex-wrap items-center justify-between gap-3">
                <h3 className="font-mono text-sm uppercase tracking-widest">Run summary</h3>
                <div className="flex flex-wrap gap-2">
                    {stable.grafana && <LinkButton href={stable.grafana}>Grafana</LinkButton>}
                    {stable.victoria_logs && <LinkButton href={stable.victoria_logs}>VictoriaLogs</LinkButton>}
                    {url && <LinkButton href={url}>10ksim {metadata.code.commit.slice(0, 7)}</LinkButton>}
                </div>
            </div>
            <div className="p-5 grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
                {summary.delivery && <DeliveryStat delivery={summary.delivery} />}
                {summary.latency_ms && <LatencyStat latency={summary.latency_ms} />}
                {sent && (
                    <Stat
                        label="Messages"
                        value={num(sent.attempted)}
                        sub={[
                            `${num(sent.failed)} failed`,
                            rate && `${rate.achieved} msg/s of ${rate.configured} configured`,
                        ]
                            .filter(Boolean)
                            .join(', ')}
                    />
                )}
                {params.num_relay_nodes != null && (
                    <Stat
                        label="Nodes"
                        value={num(params.num_relay_nodes)}
                        sub={
                            stable.start &&
                            `stable window ${stable.duration?.replace(/^0h /, '')}, ${utcTime(stable.start)} to ${utcTime(stable.end)} UTC`
                        }
                    />
                )}
            </div>
            {settings.length > 0 && (
                <div className="px-5 pb-5 flex flex-wrap gap-2">
                    {settings.map(([key, value]) => (
                        <span key={key} className="badge badge-outline badge-lg gap-2 text-base-content-secondary">
                            <span className="text-base-content-tertiary">{key}</span>
                            <span className="font-mono">{value}</span>
                        </span>
                    ))}
                </div>
            )}
        </div>
    );
}

export default RunSummary;
