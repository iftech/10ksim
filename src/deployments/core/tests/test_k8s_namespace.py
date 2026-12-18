import pytest
from kubernetes.client import ApiException

from src.deployments.core.k8s_namespace import ensure_namespace


@pytest.fixture
def api(mocker):
    api = mocker.patch("src.deployments.core.k8s_namespace.CoreV1Api").return_value
    api.read_namespace.return_value.status.phase = "Active"
    return api


def test_existing_namespace_is_reused(api):
    assert ensure_namespace("ns", object()) is False
    api.create_namespace.assert_not_called()
    api.patch_namespace.assert_not_called()
    api.delete_namespace.assert_not_called()


def test_missing_namespace_is_created(api):
    api.read_namespace.side_effect = ApiException(status=404)
    assert ensure_namespace("ns", object()) is True
    assert api.create_namespace.call_args.kwargs["body"].metadata.name == "ns"


def test_concurrent_creation_reuses_the_namespace(api):
    api.read_namespace.side_effect = [ApiException(status=404), api.read_namespace.return_value]
    api.create_namespace.side_effect = ApiException(status=409)
    assert ensure_namespace("ns", object()) is False


@pytest.mark.parametrize("operation", ["read", "create"])
@pytest.mark.parametrize("status", [403, 500])
def test_api_errors_stop_setup(api, operation, status):
    error = ApiException(status=status)
    if operation == "create":
        api.read_namespace.side_effect = ApiException(status=404)
        api.create_namespace.side_effect = error
    else:
        api.read_namespace.side_effect = error

    with pytest.raises(ApiException) as caught:
        ensure_namespace("ns", object())
    assert caught.value is error
    if operation == "read":
        api.create_namespace.assert_not_called()


def test_terminating_namespace_is_rejected(api):
    api.read_namespace.return_value.status.phase = "Terminating"
    with pytest.raises(RuntimeError, match="terminating"):
        ensure_namespace("ns", object())
