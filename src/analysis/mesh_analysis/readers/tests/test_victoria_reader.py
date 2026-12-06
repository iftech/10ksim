from unittest.mock import MagicMock

import pytest
import requests

from src.analysis.mesh_analysis.readers import victoria_reader
from src.analysis.mesh_analysis.readers.victoria_reader import ATTEMPTS, with_retries


@pytest.fixture(autouse=True)
def no_wait(mocker):
    mocker.patch.object(victoria_reader.time, "sleep")


def test_a_timeout_is_retried_and_the_next_answer_used():
    request = MagicMock(side_effect=[requests.Timeout(), ["line"]])

    assert with_retries(request) == ["line"]
    assert request.call_count == 2


def test_a_query_that_keeps_failing_raises_after_the_last_attempt():
    request = MagicMock(side_effect=requests.ConnectionError())

    with pytest.raises(requests.ConnectionError):
        with_retries(request)
    assert request.call_count == ATTEMPTS
