# Python Imports
import logging
from pathlib import Path
from typing import ClassVar, Dict, Iterable, List, Literal, Optional, Self, Type

import pandas as pd
import seaborn as sns
from pydantic import BaseModel, Field, NonNegativeInt, PositiveInt

# Project Imports
from src.analysis.cache import current_cache, file_source
from src.analysis.mesh_analysis.readers.builders.victoria_reader_builder import (
    VictoriaReaderBuilder,
)
from src.analysis.mesh_analysis.readers.file_reader import FileReader
from src.analysis.mesh_analysis.readers.reader import Reader
from src.analysis.mesh_analysis.readers.tracers.message_tracer import MessageTracer
from src.analysis.mesh_analysis.stacks.file_stack_analysis import FileStackAnalysis
from src.analysis.mesh_analysis.stacks.stack_analysis import StackAnalysis
from src.analysis.mesh_analysis.stacks.vaclab_stack_analysis import VaclabStackAnalysis

logger = logging.getLogger(__name__)
sns.set_theme()


class DataPuller(BaseModel):
    kwargs: dict = Field(default_factory=lambda: {})
    _reader_builder_cls: ClassVar[Type[Reader]]
    _stack_cls: ClassVar[Type[StackAnalysis]]
    _source_type: str
    _local_folder: Optional[Path] = None
    _jobs: PositiveInt = 6

    def with_local(self, folder: str | Path) -> Self:
        self._local_folder = Path(folder)
        self._source_type = "local"
        return self

    def is_local(self) -> bool:
        return self._source_type == "local"

    def cache_source(self) -> Optional[dict]:
        """Identify the files or bounded VictoriaLogs query used by a reliability check."""
        if self.is_local():
            return file_source(self._local_folder, "*.log")
        if self.kwargs.get("start_time") and self.kwargs.get("end_time"):
            return {"victoria": self.kwargs}
        return None

    def with_kwargs(self, kwargs: dict) -> Self:
        self.kwargs = kwargs
        if "url" in kwargs.keys():
            self._source_type = "victoria"
        elif "local_folder" in kwargs.keys():
            self.with_local(kwargs["local_folder"])
        return self

    def with_source_type(self, source: Literal["victoria", "local"]) -> Self:
        self._source_type = source
        return self

    def _make_stack(self, tracer: MessageTracer) -> StackAnalysis:
        if self._source_type != "victoria":
            raise NotImplementedError(f"Cannot build stack for type: `{self._source_type}`")
        reader_builder = VictoriaReaderBuilder(
            tracer=tracer,
            kwargs=self.kwargs,
            extra_fields=self.kwargs["extra_fields"],
        )
        cache = current_cache.get() if self.cache_source() else None
        return VaclabStackAnalysis(reader_builder, cache=cache)

    def get_all_node_dataframes(
        self,
        tracer: MessageTracer,
        stateful_sets: List[str],
        nodes_per_ss: List[NonNegativeInt],
    ) -> List[Dict[str, List[pd.DataFrame]]]:
        if self._source_type == "victoria":
            stack = self._make_stack(tracer)
            return stack.get_all_node_dataframes(stateful_sets, nodes_per_ss, self._jobs)
        elif self._source_type == "local":
            reader = FileReader(self._local_folder, tracer, self._jobs)
            cache = current_cache.get()
            if cache and (source := self.cache_source()):
                return reader.get_dataframes(cache=cache, source=source)
            return reader.get_dataframes()
        raise NotImplementedError()

    def get_pod_logs(self, tracer, pod_identifier: str, *, order_by: Optional[str] = None):
        if self._source_type == "victoria":
            stack = self._make_stack(tracer)
            return stack.get_pod_logs(pod_identifier, order_by=order_by)
        raise NotImplementedError()

    def get_number_nodes(self, stateful_sets: List[str]) -> List[int]:
        if self._source_type == "victoria":
            tracer = MessageTracer().with_wildcard_pattern()
            stack = self._make_stack(tracer)
            return stack.get_number_nodes(stateful_sets)
        elif self._source_type == "local":
            tracer = MessageTracer().with_wildcard_pattern()
            puller = FileReader(self._local_folder, tracer, self._jobs)
            stack = FileStackAnalysis(reader=puller)
            return stack.get_number_nodes(stateful_sets)
        raise NotImplementedError()

    def _dump_logs(self, nodes: Iterable[str], dump_analysis_dir: Path):
        tracer = MessageTracer().with_wildcard_pattern()
        stack = self._make_stack(tracer)
        stack.dump_node_logs(8, nodes, dump_analysis_dir)
