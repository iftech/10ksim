# Python Imports
import json
import logging
import traceback
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd
from pydantic import NonNegativeInt
from result import Err, Ok, Result

from src.analysis.cache import AnalysisCache
from src.analysis.mesh_analysis.readers.builders.victoria_reader_builder import (
    VictoriaReaderBuilder,
)
from src.analysis.mesh_analysis.readers.tracers.message_tracer import MessageTracer
from src.analysis.mesh_analysis.stacks.stack_analysis import StackAnalysis
from src.analysis.utils import path_utils
from src.analysis.utils.log_utils import apply_config, capture_current_logging, get_log_queue

logger = logging.getLogger(__name__)


import logging
from typing import List


class VaclabStackAnalysis(StackAnalysis):
    def __init__(
        self, reader_builder: VictoriaReaderBuilder, *, cache: AnalysisCache | None = None, **kwargs
    ):
        super().__init__(reader_builder, **kwargs)
        self._cache = cache

    def get_all_node_dataframes(
        self, stateful_sets: List[str], nodes_per_stateful_set: List[NonNegativeInt], n_jobs: int
    ) -> List[Dict[str, List[pd.DataFrame]]]:
        dfs, failed = [], []

        for stateful_set_name, num_nodes_in_stateful_set in zip(
            stateful_sets, nodes_per_stateful_set
        ):
            empty = []
            with ProcessPoolExecutor(
                n_jobs,
                initializer=apply_config,
                initargs=(capture_current_logging(), get_log_queue()),
            ) as executor:
                futures = {
                    executor.submit(
                        self._extract_dataframe_single_node, stateful_set_name, node_index
                    ): node_index
                    for node_index in range(num_nodes_in_stateful_set)
                }

                for i, future in enumerate(as_completed(futures)):
                    i = i + 1
                    try:
                        statefulset_name, node_index, df_dict = future.result()
                        dfs.append(df_dict)
                        if not any(len(df) for group in df_dict.values() for df in group):
                            empty.append(f"{statefulset_name}-{node_index}")
                        if i % 50 == 0 or i == num_nodes_in_stateful_set:
                            logger.info(
                                f"Processed {statefulset_name}-{node_index} {i}/{num_nodes_in_stateful_set} nodes in stateful set <{stateful_set_name}>"
                            )

                    except Exception as e:
                        failed.append(f"{stateful_set_name}-{futures[future]}")
                        logger.error(f"Error retrieving logs for node {failed[-1]}: {e}")
                        logger.error(traceback.format_exc())

            if empty:
                failed.extend(set(empty) - self._pods_with_logs(stateful_set_name))

        if failed:
            raise RuntimeError(f"No logs for {len(failed)} nodes: {', '.join(sorted(failed))}")
        return dfs

    def _pods_with_logs(self, stateful_set: str) -> Set[str]:
        """The stateful set's pods with at least one log line in the window."""
        builder = self._reader_builder.model_copy(
            update={"tracer": MessageTracer().with_wildcard_pattern()}
        )
        reader = builder.build_with_pod_name(stateful_set, uniq_by="uniq by (kubernetes.pod_name)")
        result = reader.multiline_query_info()
        if result.is_err():
            raise ValueError(result.err_value)
        return {json.loads(line)["kubernetes.pod_name"] for line in result.ok_value if line}

    def _extract_dataframe_single_node(
        self, statefulset_name: str, node_index: int
    ) -> Tuple[str, int, Dict[str, List[pd.DataFrame]]]:
        reader = self._reader_builder.build_with_statefulset(statefulset_name, node_index)
        data = reader.get_dataframes(cache=self._cache)
        return statefulset_name, node_index, data

    def _dump_logs_for_single_node(self, node: str, dump_path: Path) -> Result[Path, None]:
        reader = self._reader_builder.build_with_pod_name(node, sort_by="(_time)")
        data = reader.make_queries()

        log_name_path = dump_path / f"{node}.log"
        result = path_utils.prepare_path_for_file(log_name_path)
        if result.is_ok():
            with open(log_name_path, "w") as file:
                for element in data[0][0]:  # We will always have 1 pattern group with 1 pattern
                    file.write(f"{element[0]}\n")

            return Ok(log_name_path)
        else:
            return Err(None)

    def get_number_nodes(self, stateful_sets: List[str]) -> List[int]:
        if self._cache:
            key = (self._reader_builder.kwargs, stateful_sets)
            counts = self._cache.load("node-counts", key)
            if counts is not None:
                return counts
        num_nodes_per_stateful_set = []
        for stateful_set_prefix in stateful_sets:
            reader = self._reader_builder.build_with_pod_name(
                stateful_set_prefix, uniq_by="|uniq by (kubernetes.pod_name)"
            )
            result = reader.multiline_query_info()
            if result.is_ok():
                num_nodes_per_stateful_set.append(len(list(result.ok_value)))
            else:
                logger.error(result.err_value)
                raise ValueError(result.err_value)

        if self._cache and all(num_nodes_per_stateful_set):
            self._cache.store("node-counts", key, num_nodes_per_stateful_set)
        return num_nodes_per_stateful_set

    def dump_node_logs(self, n_jobs: int, identifiers: List[str], dump_path: Path) -> None:
        with ProcessPoolExecutor(
            n_jobs, initializer=apply_config, initargs=(capture_current_logging(), get_log_queue())
        ) as executor:
            futures_map = {
                executor.submit(self._dump_logs_for_single_node, identifier, dump_path): identifier
                for identifier in identifiers
            }

            for future in as_completed(futures_map):
                identifier = futures_map[future]
                try:
                    result = future.result()
                    match result:
                        case Ok(log_path):
                            logger.info(f"Log for {identifier} dumped successfully: {log_path}")
                        case Err(_):
                            logger.warning(
                                f"Failed to dump logs for {identifier}: {result.err_value}"
                            )
                except Exception as e:
                    logger.error(f"Error retrieving logs for node {identifier}: {e}")

    def get_pod_logs(self, identifier: str, *, order_by: Optional[str] = None) -> List[str]:
        reader = self._reader_builder.build_with_pod_identifier(identifier, order_by=order_by)
        data = reader.make_queries(cache=self._cache)

        return data
