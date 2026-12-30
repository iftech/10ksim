# Python Imports
import logging
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Literal, Self, Tuple

import pandas as pd
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

LogFormat = Literal["TEXT", "JSON"]


@dataclass
class TracePair:
    regex: str | None
    convert: Callable[[List[str]], pd.DataFrame]


@dataclass
class PatternGroup:
    name: str
    trace_pairs: List[TracePair]
    query: str
    fields: List[str] = field(default_factory=lambda: ["_msg"])


class MessageTracer(BaseModel):
    patterns: List[PatternGroup] = Field(default_factory=list)
    extra_fields: List[str] = Field(default_factory=list)

    def cache_key(self) -> tuple:
        """Only matching is cached. Converters always run on the matched rows."""
        groups = [
            (g.name, g.query, g.fields, [pair.regex for pair in g.trace_pairs])
            for g in self.patterns
        ]
        return type(self).__name__, self.extra_fields, groups

    def _with_json_pattern(
        self,
        name: str,
        message: str,
        fields: List[str],
        convert: Callable[[List], pd.DataFrame],
        *,
        condition: str = "",
    ) -> Self:
        """Read flattened VictoriaLogs fields in the order expected by the text converter."""
        query = f'(log.msg:i("{message}") OR i("{message}"))'
        if condition:
            query += f" AND {condition}"
        self.patterns.append(
            PatternGroup(
                name=name,
                trace_pairs=[TracePair(regex=None, convert=convert)],
                query=query,
                fields=[f"log.{key}" for key in fields],
            )
        )
        return self

    def _trace_all_logs(self, parsed_logs: List) -> List:
        return parsed_logs

    def with_wildcard_pattern(self) -> Self:
        self.patterns.append(
            PatternGroup(
                "wildcard",
                [TracePair(regex="(.*)", convert=self._trace_all_logs)],
                query="*",
            )
        )
        return self

    def trace(self, parsed_logs: List[List[Tuple]]) -> Dict[str, List[pd.DataFrame]]:
        """
        :type parsed_logs: List[List[List]]
        :param parsed_logs: List of groups of matched patterns.
        For example, for Waku logs, you might have 2 groups (received, sent),
        each having 3 trace_pairs, each containing lists representing matched regexs.
        """

        def convert_logs(pattern_group, log_group):
            return [pattern_group.trace_pairs[i].convert(log) for i, log in enumerate(log_group)]

        result = {
            pattern_group.name: convert_logs(pattern_group, log_group)
            for pattern_group, log_group in zip(self.patterns, parsed_logs)
        }
        return result
