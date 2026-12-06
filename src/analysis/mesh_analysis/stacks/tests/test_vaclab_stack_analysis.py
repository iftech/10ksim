from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

import pytest
import requests

from src.analysis.mesh_analysis.stacks import vaclab_stack_analysis
from src.analysis.mesh_analysis.stacks.vaclab_stack_analysis import VaclabStackAnalysis


def test_a_node_without_logs_fails_the_pull(mocker):
    mocker.patch.object(
        vaclab_stack_analysis, "ProcessPoolExecutor", lambda n, **_: ThreadPoolExecutor(n)
    )
    mocker.patch.object(vaclab_stack_analysis, "capture_current_logging")
    mocker.patch.object(vaclab_stack_analysis, "get_log_queue")
    stack = VaclabStackAnalysis(MagicMock())

    def extract(name, index):
        if index == 1:
            raise requests.Timeout()
        return name, index, {}

    mocker.patch.object(stack, "_extract_dataframe_single_node", side_effect=extract)

    with pytest.raises(RuntimeError, match="No logs for 1 nodes: pod-1"):
        stack.get_all_node_dataframes(["pod"], [3], n_jobs=2)
