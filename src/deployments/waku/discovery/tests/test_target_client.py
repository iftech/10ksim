from datetime import datetime, timedelta, timezone

import pytest
from kubernetes.client import ApiClient, ApiException

from src.deployments.waku.discovery import target_client

NOW = datetime(2026, 12, 14, 20, tzinfo=timezone.utc)


@pytest.fixture
async def client():
    with ApiClient() as api:
        client = target_client.TargetClient(api, "test", request_concurrency=2, log_poll_interval=1)
        yield client
        await client.close()


async def test_registration_retries_transient_errors_and_waits_for_renewal(
    client, tmp_path, mocker
):
    mocker.patch.object(target_client, "utcnow", return_value=NOW)
    mocker.patch.object(target_client.asyncio, "sleep")
    declaration = '{"ts":"2026-12-14T19:00:00Z","msg":"Added provided service","service":"/rare","serviceId":"hash"}'

    def acceptance(peer, age):
        time = (NOW - timedelta(seconds=age)).isoformat()
        return f'{{"ts":"{time}","msg":"Advert accepted","registrar":"{peer}","serviceId":"hash"}}'

    logs = mocker.patch.object(
        client,
        "logs",
        side_effect=[
            *(ApiException(status=status) for status in (500, 502, 503, 504)),
            "\n".join(
                [declaration, acceptance("a", 890), acceptance("b", 780), acceptance("c", 779)]
            ),
            "\n".join([acceptance("a", 30), acceptance("b", 10)]),
        ],
    )
    result = await client.wait_for_registration(
        "target",
        "/rare",
        {"a", "b", "c"},
        10,
        tmp_path / "events",
        minimum_registrars=2,
        window_seconds=120,
    )
    assert logs.await_count == 6
    assert result["registrar_count"] == 3
    assert result["valid_until"] == (NOW + timedelta(seconds=870)).isoformat()


async def test_registration_does_not_retry_forbidden(client, tmp_path, mocker):
    logs = mocker.patch.object(client, "logs", side_effect=ApiException(status=403))
    with pytest.raises(ApiException):
        await client.wait_for_registration("target", "/rare", {"a"}, 10, tmp_path / "events")
    logs.assert_awaited_once()


async def test_clock_offset_uses_controller_midpoint_minus_pod_time(client, mocker):
    mocker.patch.object(target_client, "utcnow", side_effect=[NOW, NOW + timedelta(seconds=0.2)])
    mocker.patch.object(target_client, "stream", return_value="2026-12-14T20:00:00.350000000Z\n")
    assert await client.clock_offset("probe") == {
        "clock_offset_seconds": -0.25,
        "clock_round_trip_seconds": 0.2,
    }


async def test_clock_sample_is_optional_when_exec_is_forbidden(client, mocker):
    mocker.patch.object(target_client, "stream", side_effect=ApiException(status=403))
    result = await client.clock_offset("probe")
    assert result["clock_offset_seconds"] is None
    assert result["clock_offset_error"] == "ApiException"


async def test_clock_sample_requires_a_timezone(client, mocker):
    mocker.patch.object(target_client, "stream", return_value="2026-12-14T20:00:00")
    result = await client.clock_offset("probe")
    assert result["clock_offset_seconds"] is None
    assert result["clock_offset_error"] == "ValueError"
