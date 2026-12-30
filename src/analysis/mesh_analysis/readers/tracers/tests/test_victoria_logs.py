"""Exercise the query builder, streamed VictoriaLogs records and analyzer together."""

import json
from io import BytesIO

import pandas as pd
import pytest
import requests

from src.analysis.mesh_analysis.analyzers.nimlibp2p_analyzer import Nimlibp2pAnalyzer
from src.analysis.mesh_analysis.analyzers.waku.waku_analyzer import WakuAnalyzer
from src.analysis.mesh_analysis.readers import victoria_reader
from src.analysis.mesh_analysis.readers.builders.victoria_reader_builder import (
    VictoriaReaderBuilder,
)
from src.analysis.mesh_analysis.readers.file_reader import FileReader
from src.analysis.mesh_analysis.readers.tracers.nimlibp2p_tracer import Nimlibp2pTracer
from src.analysis.mesh_analysis.readers.tracers.waku_tracer import WakuTracer

POD = "kubernetes.pod_name"
NODE = "kubernetes.pod_node_name"
META = {POD: "relay-2-0", NODE: "host-1"}
SENT = 1785892519584947712
RECEIVED = 1785892519583493632


def response(body, status=200):
    stream = requests.Response()
    stream.status_code = status
    stream.raw = BytesIO(body)
    return stream


def read_logs(mocker, tracer, *responses):
    """One HTTP response per query. Leave field extraction and conversion to the real reader."""
    post = mocker.patch("src.analysis.mesh_analysis.readers.victoria_reader.requests.post")
    post.side_effect = [
        response(b"\n".join(json.dumps(record).encode() for record in records))
        for records in responses
    ]
    reader = VictoriaReaderBuilder(
        tracer=tracer, kwargs={"url": "http://logs"}
    ).build_with_statefulset("relay-2", 0)
    frames = reader.get_dataframes()
    return frames, [call.kwargs["params"]["query"] for call in post.call_args_list]


@pytest.mark.parametrize("structured", [False, True])
def test_nimlibp2p_preserves_timestamps_negative_delays_and_pod_metadata(mocker, structured):
    analyzer = Nimlibp2pAnalyzer()
    if structured:
        analyzer.with_log_format("JSON")
        received = {
            "log.msgId": "42",
            "log.sentAt": str(SENT),
            "log.current": str(RECEIVED),
            "log.delayMs": "-1",
        }
        sent = {"log.msgId": "42", "log.timestamp": str(SENT)}
    else:
        received = {
            "_msg": f"Received message msgId=42 sentAt={SENT} current={RECEIVED} delayMs=-1"
        }
        sent = {"_msg": f"Sent message msgId=42 timestamp={SENT}"}

    tracer = analyzer.reliability_tracer([POD, NODE])
    frames, _ = read_logs(mocker, tracer, [META | received], [META | sent])
    deliveries, sends = analyzer._merge_dfs([frames], has_shard=False)
    assert deliveries.index.tolist() == [(42, pd.Timestamp(RECEIVED))]
    assert sends.index.tolist() == [(42, pd.Timestamp(SENT))]
    assert deliveries.iloc[0]["sentAt"] == pd.Timestamp(SENT)
    assert deliveries.iloc[0]["delayMs"] == "-1"
    assert deliveries.iloc[0][POD] == sends.iloc[0][POD] == META[POD]
    assert deliveries.iloc[0][NODE] == sends.iloc[0][NODE] == META[NODE]


@pytest.mark.parametrize("structured", [False, True])
def test_waku_counts_each_delivery_and_send_once(mocker, structured):
    analyzer = WakuAnalyzer()
    if structured:
        analyzer.with_log_format("JSON")
        received = META | {"log.receivedTime": str(RECEIVED)}
        sent = META | {"log.sentTime": str(SENT), "log.my_peer_id": "sender"}
        responses = [
            [
                received
                | {"log.my_peer_id": "relay", "log.from_peer_id": "peer", "log.msg_hash": "0xa"}
            ],
            [
                received
                | {"log.my_peer_id": "relay", "log.peer_id": "client", "log.msg_hash": "0xb"}
            ],
            [received | {"log.peer_id": "legacy", "log.msg_hash": "0xc"}],
            [sent | {"log.to_peer_id": "direct", "log.msg_hash": "0xa"}],
            [sent | {"log.peer_id": "mix", "log.msg_hash": "0xb"}],
        ]
    else:
        responses = [
            [
                META
                | {
                    "_msg": f"Received relay message my_peer_id=relay msg_hash=0xa from_peer_id=peer receivedTime={RECEIVED}"
                },
                META
                | {
                    "_msg": f"Handling lightpush request my_peer_id=relay peer_id=client msg_hash=0xb receivedTime={RECEIVED}"
                },
                META
                | {
                    "_msg": f'handling lightpush request topics="waku lightpush legacy" peer_id=legacy msg_hash=0xc receivedTime={RECEIVED}'
                },
            ],
            [
                META
                | {
                    "_msg": f"Sent relay message my_peer_id=sender msg_hash=0xa to_peer_id=direct sentTime={SENT}"
                },
                META
                | {
                    "_msg": f"sent relay message publishWithConn my_peer_id=sender peer_id=mix msg_hash=0xb sentTime={SENT}"
                },
            ],
        ]

    frames, queries = read_logs(mocker, analyzer.reliability_tracer([POD]), *responses)
    if structured:
        # Legacy rows have a subset of the modern fields. The queries must be disjoint.
        _, modern, legacy, direct, mix = queries
        assert 'log.msg:i("handling lightpush request")' in modern
        assert 'log.topics:i("waku lightpush legacy")' in modern
        assert " AND NOT " in modern and modern.replace(" AND NOT ", " AND ") == legacy
        assert 'log.msg:i("publishWithConn")' in direct
        assert " AND NOT " in direct and direct.replace(" AND NOT ", " AND ") == mix

    deliveries, sends = analyzer._merge_dfs([frames], has_shard=True)
    assert deliveries.index.tolist() == [
        (2, key, pd.Timestamp(RECEIVED)) for key in ("0xa", "0xb", "0xc")
    ]
    assert deliveries["sender_peer_id"].tolist() == ["peer", "client", "legacy"]
    assert deliveries["receiver_peer_id"].tolist() == ["relay", "relay", "Unknown"]
    analyzer.adjust_dfs([deliveries, sends])
    assert deliveries["receiver_peer_id"].tolist() == ["relay"] * 3
    assert sends.index.tolist() == [(2, key, pd.Timestamp(SENT)) for key in ("0xa", "0xb")]
    assert sends["receiver_peer_id"].tolist() == ["direct", "mix"]
    assert sends["sender_peer_id"].tolist() == ["sender", "sender"]


def test_waku_latency_groups_read_structured_fields(mocker):
    tracer = (
        WakuTracer()
        .with_lightpush_handled_pattern_group("JSON")
        .with_filter_received_pattern_group("JSON")
        .with_extra_fields([POD])
    )
    common = META | {"log.msg_hash": "0xaa", "log.receivedTime": str(RECEIVED)}
    frames, _ = read_logs(
        mocker,
        tracer,
        [common | {"log.my_peer_id": "service", "log.peer_id": "client"}],
        [common | {"log.peerId": "server"}],
    )
    handled = frames["lightpush_handled"][0].iloc[0]
    pushed = frames["filter_received"][0].iloc[0]
    assert (handled["receiver_peer_id"], handled["sender_peer_id"]) == ("service", "client")
    assert pushed["sender_peer_id"] == "server"
    assert handled["msg_hash"] == pushed["msg_hash"] == "0xaa"
    assert handled["timestamp"] == pushed["timestamp"] == pd.Timestamp(RECEIVED)


def test_missing_fields_skip_only_the_incomplete_row(mocker, caplog):
    tracer = Nimlibp2pAnalyzer(log_format="JSON").reliability_tracer([POD])
    frames, _ = read_logs(
        mocker,
        tracer,
        [],
        [META | {"log.msgId": "1"}, META | {"log.msgId": "2", "log.timestamp": str(SENT)}],
    )
    assert "log.timestamp" in caplog.text
    assert frames["sent"][0]["msgId"].tolist() == [2]
    assert frames["received"][0].empty


def test_structured_victoria_fields_are_unavailable_for_local_files(tmp_path):
    tracer = WakuAnalyzer(log_format="JSON").reliability_tracer([POD])
    with pytest.raises(ValueError, match="VictoriaLogs"):
        FileReader(tmp_path, tracer, n_jobs=1)


@pytest.mark.parametrize(
    "status, error, attempts",
    [
        (500, requests.HTTPError, victoria_reader.ATTEMPTS),
        (400, requests.HTTPError, 1),
        (200, ValueError, 1),
    ],
)
def test_reader_retries_only_server_errors(mocker, status, error, attempts):
    sleep = mocker.patch.object(victoria_reader.time, "sleep")
    post = mocker.patch.object(
        requests,
        "post",
        side_effect=[response(b"invalid response", status) for _ in range(attempts)],
    )
    tracer = WakuTracer().with_sent_pattern_group("JSON")
    reader = VictoriaReaderBuilder(
        tracer=tracer, kwargs={"url": "http://logs"}
    ).build_with_statefulset("relay-2", 0)
    with pytest.raises(error, match="Non-JSON line" if status == 200 else None):
        reader.get_dataframes()
    assert post.call_count == attempts
    assert sleep.call_count == attempts - 1


@pytest.mark.parametrize("log_format", ["TEXT", "JSON"])
def test_interrupted_stream_retries_without_duplicating_partial_results(mocker, log_format):
    sleep = mocker.patch.object(victoria_reader.time, "sleep")
    if log_format == "JSON":
        record = {"log.msgId": "42", "log.timestamp": str(SENT)}
    else:
        record = {"_msg": f"Sent message msgId=42 timestamp={SENT}"}
    line = json.dumps(META | record).encode()

    def interrupted():
        yield line
        raise requests.Timeout()

    first = response(b"")
    mocker.patch.object(first, "iter_lines", side_effect=interrupted)
    post = mocker.patch.object(requests, "post", side_effect=[first, response(line)])
    tracer = Nimlibp2pTracer().with_sent_pattern_group(log_format).with_extra_fields([POD])
    reader = VictoriaReaderBuilder(
        tracer=tracer, kwargs={"url": "http://logs"}
    ).build_with_statefulset("relay-2", 0)

    (sent,) = reader.get_dataframes()["sent"]

    assert sent["msgId"].tolist() == [42]
    assert sent[POD].tolist() == [META[POD]]
    assert post.call_count == 2
    assert all(call.kwargs["timeout"] == victoria_reader.TIMEOUT_S for call in post.call_args_list)
    sleep.assert_called_once_with(victoria_reader.RETRY_WAIT_S)
