"""Exercise cached and fresh reliability checks with local logs and simulated queries."""

import pandas as pd
import pytest

from src.analysis.mesh_analysis.analyzers.data_puller import DataPuller
from src.analysis.mesh_analysis.analyzers.nimlibp2p_analyzer import Nimlibp2pAnalyzer
from src.analysis.mesh_analysis.analyzers.waku.waku_analyzer import WakuAnalyzer
from src.analysis.mesh_analysis.readers.tracers.waku_tracer import WakuTracer

STACK = {
    "url": "http://logs",
    "namespace": "run-1",
    "start_time": "2026-01-01T00:00:00",
    "end_time": "2026-01-01T01:00:00",
}
SENT = "1767225600000000123"
RECEIVED = "1767225600000000000"


@pytest.fixture
def fetch(mocker):
    def rows(tracer, sets, counts):
        metadata = [sets[0] + "-0", "host"][: len(tracer.extra_fields)]
        if isinstance(tracer, WakuTracer):
            received = ["001", "0x0001", "002", RECEIVED, *metadata]
            sent = ["002", "0x0001", "001", SENT, *metadata]
        else:
            received = ["42", SENT, RECEIVED, "-1", *metadata]
            sent = ["42", SENT, *metadata]
        # Populate one delivery and one send. Keep other Waku groups empty.
        logs = [[[] for _ in group.trace_pairs] for group in tracer.patterns]
        logs[0][0].append(received)
        sent_idx = next(i for i, group in enumerate(tracer.patterns) if group.name == "sent")
        logs[sent_idx][0].append(sent)
        return [tracer.trace(logs)]

    return mocker.patch.object(DataPuller, "get_all_node_dataframes", side_effect=rows)


def check(folder, cls=Nimlibp2pAnalyzer, *, puller=None, expected=1, nodes=1, **options):
    analyzer = cls(dump_analysis_dir=folder, **options)
    analyzer.with_data_puller(puller or DataPuller().with_kwargs(STACK))
    analyzer.with_reliability_check(["relay-2"], [nodes], 1, expected)
    (result,) = analyzer.run()
    assert result.status != "error", result.intermediates
    return result


@pytest.mark.parametrize("cls", [Nimlibp2pAnalyzer, WakuAnalyzer])
@pytest.mark.parametrize("log_format", ["TEXT", "JSON"])
def test_cache_hit_preserves_frames_and_reruns_checks(tmp_path, fetch, cls, log_format, mocker):
    verify = mocker.spy(cls, "_has_message_reliability_issues")
    options = dict(enable_cache=True, log_format=log_format)
    assert check(tmp_path, cls, **options).status == "passed"
    assert check(tmp_path, cls, expected=2, **options).status == "failed"
    assert fetch.call_count == 1
    assert verify.call_count == 2
    for idx in (4, 5):
        original, cached = [call.args[idx] for call in verify.call_args_list]
        pd.testing.assert_frame_equal(original, cached)


@pytest.mark.parametrize("damage", ["missing", "corrupt", "truncated", "legacy", "bad_metadata"])
def test_unusable_summaries_are_rebuilt(tmp_path, fetch, damage):
    check(tmp_path, enable_cache=True)
    summary = tmp_path / "summary"
    manifest = summary / "reliability-cache.json"
    if damage == "missing":
        (summary / "sent.csv").unlink()
    elif damage == "corrupt":
        (summary / "received.csv").write_bytes(b"\xff")
    elif damage == "truncated":
        path = summary / "received.csv"
        path.write_text(path.read_text().splitlines()[0] + "\n")
    elif damage == "legacy":
        manifest.unlink()
    else:
        manifest.write_text("{")
    assert check(tmp_path, enable_cache=True).status == "passed"
    assert check(tmp_path, enable_cache=True).status == "passed"
    assert fetch.call_count == 2


def test_cache_disabled_by_default_even_with_existing_summaries(tmp_path, fetch):
    check(tmp_path, enable_cache=True)
    check(tmp_path)
    assert fetch.call_count == 2


def test_refresh_replaces_the_existing_summary(tmp_path, fetch):
    check(tmp_path, enable_cache=True)
    check(tmp_path, refresh_cache=True)
    check(tmp_path, enable_cache=True)
    assert fetch.call_count == 2


def test_failed_second_write_does_not_cache_partial_results(tmp_path, fetch):
    summary = tmp_path / "summary"
    (summary / "sent.csv").mkdir(parents=True)
    assert check(tmp_path, enable_cache=True).status == "passed"
    assert (summary / "received.csv").is_file()
    assert not (summary / "reliability-cache.json").exists()


def test_cache_miss_when_input_changes(tmp_path, fetch):
    check(tmp_path, enable_cache=True)
    check(tmp_path, enable_cache=True, log_format="JSON")
    other = DataPuller().with_kwargs(STACK | {"namespace": "run-2"})
    check(tmp_path, enable_cache=True, log_format="JSON", puller=other)
    check(tmp_path, enable_cache=True, log_format="JSON", puller=other, nodes=2)
    assert fetch.call_count == 4


def test_local_log_change_invalidates_cached_summary(tmp_path, mocker):
    path = tmp_path / "relay-2-0.log"
    lines = (
        f"Sent message msgId=42 timestamp={SENT}\n"
        f"Received message msgId=42 sentAt={SENT} current={RECEIVED} delayMs=-1\n"
    )
    path.write_text(lines)
    puller = DataPuller().with_local(str(tmp_path))
    puller._jobs = 1
    fetch = mocker.spy(DataPuller, "get_all_node_dataframes")
    for _ in range(2):
        assert check(tmp_path, enable_cache=True, puller=puller).status == "passed"
    assert fetch.call_count == 1
    path.write_text(lines + lines.replace("msgId=42", "msgId=43"))
    assert check(tmp_path, enable_cache=True, puller=puller, expected=2).status == "passed"
    assert fetch.call_count == 2


@pytest.mark.parametrize("folder", [True, False])
def test_unbounded_queries_and_missing_dump_dir_skip_cache(tmp_path, fetch, folder):
    puller = DataPuller().with_kwargs({"url": "http://logs"}) if folder else None
    for _ in range(2):
        check(tmp_path if folder else None, enable_cache=True, puller=puller)
    assert fetch.call_count == 2
    assert not (tmp_path / "summary/reliability-cache.json").exists()
