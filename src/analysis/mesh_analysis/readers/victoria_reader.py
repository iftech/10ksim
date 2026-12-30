# Python Imports
import json
import logging
import re
import time
from typing import Callable, Dict, Iterator, List, Optional, Tuple, TypeVar

import pandas as pd
import requests
from result import Err, Ok, Result

# Project Imports
from src.analysis.cache import AnalysisCache
from src.analysis.mesh_analysis.readers.reader import Reader
from src.analysis.mesh_analysis.readers.tracers.message_tracer import MessageTracer

logger = logging.getLogger(__name__)

# (connect, read) seconds; read is the wait between bytes, not the whole query.
TIMEOUT_S = (10, 600)
ATTEMPTS = 3
RETRY_WAIT_S = 30

T = TypeVar("T")


def with_retries(request: Callable[[], T]) -> T:
    """`request()`, tried again after a timeout, a dropped connection or a 5xx answer."""
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return request()
        except requests.RequestException as e:
            client_error = e.response is not None and e.response.status_code < 500
            if client_error or attempt == ATTEMPTS:
                raise
            logger.warning(f"VictoriaLogs request failed (attempt {attempt}/{ATTEMPTS}): {e}")
            time.sleep(RETRY_WAIT_S)


class VictoriaReader(Reader):
    def __init__(
        self,
        tracer: Optional[MessageTracer],
        victoria_config_query: Dict,
        extra_fields: Optional[List[str]] = None,
    ):
        """
        :param tracer: MessageTracer instance to retrieve raw message patterns from Victoria.
        :param victoria_config_query: Configuration for the Victoria query. This allows to do a first filtering by the
        monitoring stack retrieving only the lines we are interested in, saving time in the parsing process.
        """
        self._tracer: MessageTracer = tracer
        self._config_query = victoria_config_query

    def _fetch_data(self, url: str, headers: Dict, params: Dict, fields: List[str]):
        logger.debug(f"Fetching {params}")
        logs = with_retries(lambda: self._fetch_once(url, headers, params, fields))
        logger.debug(f"Fetched {len(logs)} log lines")
        return logs

    def _fetch_once(self, url: str, headers: Dict, params: Dict, fields: List[str]):
        logs = []
        with requests.post(
            url=url, headers=headers, params=params, stream=True, timeout=TIMEOUT_S
        ) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as e:
                    raise ValueError(f"Non-JSON line from VictoriaLogs: {line}") from e
                try:
                    logs.append(tuple(record[key] for key in fields))
                except KeyError as e:
                    logger.warning("Skipping VictoriaLogs record missing field %s", e)
        return logs

    def make_queries(self, *, cache: AnalysisCache | None = None) -> List[List[Tuple]]:
        if cache is None:
            return self._match_queries()
        key = (self._config_query, self._tracer.cache_key())
        rows = cache.load("victoria-logs", key)
        if rows is None:
            rows = self._match_queries()
            if any(matches for group in rows for matches in group):
                cache.store("victoria-logs", key, rows)
        return rows

    def _match_queries(self) -> List[List[Tuple]]:
        """
        This function returns a list of lists, structured hierarchically as follows:
        - The outer list corresponds to the pattern groups.
        - Each element in the outer list is a list representing a specific pattern group.
        - Within each pattern group list, there are sublists, one for each pattern in that group.
        - Each sublist contains the lines that match the corresponding pattern.

        The result is organized as [pattern_groups -> patterns -> matched_lines], where:
        - Each pattern group can have multiple patterns.
        - Each pattern can match multiple lines.
        """
        params = self._config_query["params"]
        if isinstance(params, Dict):
            params = [params]

        results = [[] for _ in self._tracer.patterns]
        for i, pattern_group in enumerate(self._tracer.patterns):
            logs = self._fetch_data(
                self._config_query["url"],
                self._config_query["headers"],
                params[i],
                pattern_group.fields + self._tracer.extra_fields,
            )
            query_results = [[] for _ in pattern_group.trace_pairs]
            for log_line in logs:
                for j, trace_pair in enumerate(pattern_group.trace_pairs):
                    pattern = trace_pair.regex
                    if pattern is None:
                        query_results[j].append(list(log_line))
                        continue
                    match = re.search(pattern, log_line[0])
                    if match:
                        match_as_list = list(match.groups())
                        match_as_list.extend(log_line[1:])
                        query_results[j].append(match_as_list)

            results[i].extend(query_results)

        return results

    def get_dataframes(
        self, *, cache: AnalysisCache | None = None
    ) -> Dict[str, List[pd.DataFrame]]:
        results = self.make_queries(cache=cache)
        dfs = self._tracer.trace(results)

        return dfs

    def single_query_info(self) -> Result[Dict, requests.Response]:
        response = requests.post(**self._config_query)
        if response.status_code != 200:
            logger.error(f"Request failed with status code: {response.status_code}")
            return Err(response)

        try:
            data = response.json()
            return Ok(data)
        except json.decoder.JSONDecodeError as e:
            logger.error(f"Failed to decode JSON: {e}")
            logger.error(f"Response content: {response.content}")

            return Err(response)

    def multiline_query_info(self) -> Result[Iterator, str]:
        response = with_retries(self._post_multiline)
        if response.status_code != 200:
            logger.error(f"Request failed with status code: {response.status_code}")
            return Err(response.text)

        try:
            data = response.iter_lines()
            return Ok(data)
        except json.decoder.JSONDecodeError as e:
            logger.error(f"Failed to decode JSON: {e}")
            logger.error(f"Response content: {response.content}")

            return Err(response.text)

    def _post_multiline(self) -> requests.Response:
        response = requests.post(
            self._config_query["url"],
            headers=self._config_query["headers"],
            params=self._config_query["params"],
            timeout=TIMEOUT_S,
        )
        if response.status_code >= 500:
            response.raise_for_status()
        return response
