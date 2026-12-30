from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

from src.analysis.mesh_analysis.stacks import vaclab_stack_analysis
from src.analysis.mesh_analysis.stacks.vaclab_stack_analysis import VaclabStackAnalysis

LINES = {"received": [pd.DataFrame({"msgId": [1]})]}
NO_LINES = {"received": [pd.DataFrame()]}


@pytest.fixture
def stack(mocker):
    mocker.patch.object(
        vaclab_stack_analysis, "ProcessPoolExecutor", lambda n, **_: ThreadPoolExecutor(n)
    )
    mocker.patch.object(vaclab_stack_analysis, "capture_current_logging")
    mocker.patch.object(vaclab_stack_analysis, "get_log_queue")
    return VaclabStackAnalysis(MagicMock())


def test_a_node_whose_query_fails_fails_the_pull(mocker, stack):
    def extract(name, index):
        if index == 1:
            raise requests.Timeout()
        return name, index, LINES

    mocker.patch.object(stack, "_extract_dataframe_single_node", side_effect=extract)

    with pytest.raises(RuntimeError, match="No logs for 1 nodes: pod-1"):
        stack.get_all_node_dataframes(["pod"], [3], n_jobs=2)


def test_an_empty_node_fails_the_pull_only_if_it_logged_nothing(mocker, stack):
    mocker.patch.object(
        stack,
        "_extract_dataframe_single_node",
        side_effect=lambda name, index: (name, index, LINES if index == 2 else NO_LINES),
    )
    mocker.patch.object(stack, "_pods_with_logs", return_value={"pod-0", "pod-2"})

    with pytest.raises(RuntimeError, match="No logs for 1 nodes: pod-1"):
        stack.get_all_node_dataframes(["pod"], [3], n_jobs=2)
