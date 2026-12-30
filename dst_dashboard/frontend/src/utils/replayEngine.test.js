import ReplayEngine from './replayEngine';

function engineFor(pods, msgs) {
    global.ResizeObserver = class { observe() {} disconnect() {} };
    const el = { addEventListener() {}, clientWidth: 800, clientHeight: 600 };
    const engine = new ReplayEngine({ net: el, strip: el, timeline: el, onChange() {} });
    engine.kick = () => {};
    const nodes = { name: pods, host: pods.map(() => 'h'), start: pods.map((_, i) => i), boot: pods.map((n) => n.startsWith('bootstrap')) };
    engine.setData({ nodes, msgs, metrics: {}, window: [0, 5000], span: [0, 5000], marks: {}, slowMs: 250 });
    return engine;
}

const msg = (t0) => ({ i: 0, pub: 0, t0, n: 0, max: null, slow: 0, lat: [] });

test.each([[['pod-0']], [['pod-0', 'bootstrap-0']], [['pod-0', 'pod-1']]])('a run of %j lays out', (pods) => {
    const engine = engineFor(pods, [msg(0)]);

    expect(engine.labels.length).toBe(pods.filter((n) => n.startsWith('pod')).length);
});

test('stepping from a gap between messages goes to the neighbours', () => {
    const engine = engineFor(['pod-0'], [msg(0), msg(1000), msg(60000)]);
    engine.S.clock = 30000;

    engine.step(1);
    expect(engine.S.sel).toBe(2);
    engine.follow();
    engine.S.clock = 30000;
    engine.step(-1);
    expect(engine.S.sel).toBe(1);
});
