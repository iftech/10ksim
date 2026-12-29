import pytest
from kubernetes.client import ApiClient, ApiException

from src.deployments.waku.discovery import target_client


@pytest.fixture
async def client():
    with ApiClient() as api:
        client = target_client.TargetClient(api, "test", request_concurrency=2, log_poll_interval=1)
        yield client
        await client.close()


async def test_registration_does_not_retry_forbidden(client, tmp_path, mocker):
    logs = mocker.patch.object(client, "logs", side_effect=ApiException(status=403))
    with pytest.raises(ApiException):
        await client.wait_for_registration("target", "/rare", {"a"}, 10, tmp_path / "events")
    logs.assert_awaited_once()
