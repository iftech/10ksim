# Python Imports
import logging
from typing import Dict, List, Self

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

# Project Imports
from src.analysis.mesh_analysis.analyzers.analyzer import AnalysisResult, Analyzer, OnFail
from src.analysis.mesh_analysis.readers.tracers.service_discovery_tracer import (
    ServiceDiscoveryTracer,
)
from src.analysis.utils.file_utils import dump_df_as_csv

logger = logging.getLogger(__name__)
sns.set_theme()


class ServiceDiscoveryAnalyzer(Analyzer):
    def with_discovery_analysis(self, *, on_fail: OnFail = "stop") -> Self:
        return self._with_parameterized_check(
            self._analyze_discovery,
            on_fail=on_fail,
        )

    def _analyze_discovery(self) -> AnalysisResult:
        extra_fields = self.data_puller.kwargs.get("extra_fields")
        tracer = (
            ServiceDiscoveryTracer()
            .with_extra_fields(extra_fields)
            #.with_starting_discovery_pattern()
            .with_found_peer_discovery_pattern()
        )

        name = "discoverer"
        statefulsets = [ss for ss in self.data_puller.kwargs["stateful_sets"] if name in ss]
        indexes = [self.data_puller.kwargs["stateful_sets"].index(ss) for ss in statefulsets]
        nodes_per_statefulset = [
            self.data_puller.kwargs["nodes_per_statefulset"][index] for index in indexes
        ]

        dfs = self.data_puller.get_all_node_dataframes(tracer, statefulsets, nodes_per_statefulset)

        #starting_df = self._get_trace_df(dfs, "start_discovery")
        found_df = self._get_trace_df(dfs, "found_provider")
        if found_df.empty:
            reason = "No service discovery start or found-peer logs were returned"
            logger.warning(reason)
            return AnalysisResult(
                name="service_discovery",
                status="skipped",
                intermediates={
                    "reason": reason,
                    "raw_dfs": dfs,
                },
            )
        # TODO: Como está el estado de analyzar datos localmente
        # dump_df_as_csv(starting_df, self.dump_analysis_dir / "starting_df.csv")
        dump_df_as_csv(found_df, self.dump_analysis_dir / "found_df.csv")

        #discovery_df = self._build_discovery_latency_df(starting_df, found_df)

        # dump_df_as_csv(found_df, self.dump_analysis_dir / "discovery.csv")
        #if discovery_df.empty:
        #    reason = "No found-peer logs matched a preceding service discovery start"
        #    logger.warning(reason)
        #    return AnalysisResult(
        #        name="service_discovery",
        #        status="skipped",
        #        intermediates={
        #            "reason": reason,
        #            "raw_dfs": dfs,
        #            "discovery_df": discovery_df,
        #        },
        #    )

        self._plot_discovery_latency(found_df)

        return AnalysisResult(
            name="service_discovery",
            status="passed",
            intermediates={
                "discovery_df": found_df,
                "raw_dfs": dfs,
            },
        )

    def _get_trace_df(self, dfs: List[Dict[str, List[pd.DataFrame]]], key: str) -> pd.DataFrame:
        trace_dfs = []
        for stateful_set_dfs in dfs:
            trace_dfs.extend(stateful_set_dfs.get(key, []))

        if not trace_dfs:
            return pd.DataFrame()

        return pd.concat(trace_dfs, ignore_index=True)

    def _build_discovery_latency_df(self, starting_df: pd.DataFrame, found_df: pd.DataFrame):
        starting_df = starting_df.copy()
        found_df = found_df.copy()

        starting_df["starting_time"] = pd.to_datetime(starting_df["starting_time"], utc=True)
        found_df["found_time"] = pd.to_datetime(found_df["found_time"], utc=True)

        starting_df = starting_df.sort_values("starting_time")
        found_df = found_df.sort_values("found_time")
        by_columns = [
            column
            for column in ["serviceId", "kubernetes.pod_name", "kubernetes.pod_node_name"]
            if column in starting_df.columns and column in found_df.columns
        ]

        result = pd.merge_asof(
            found_df,
            starting_df,
            left_on="found_time",
            right_on="starting_time",
            by=by_columns,
            direction="backward",
        )
        result = result.dropna(subset=["starting_time"])
        result["elapsed_time"] = (
            result["found_time"] - result["starting_time"]
        ).dt.total_seconds() * 1000

        return result

    def _get_discovery_latency_plot_df(self, discovery_df: pd.DataFrame) -> pd.DataFrame:
        discovery_df = discovery_df.copy()
        discovery_df["elapsedMs"] = pd.to_numeric(
            discovery_df["elapsedMs"],
            errors="coerce",
        )
        return discovery_df.dropna(subset=["elapsedMs"])

    def _plot_discovery_latency(self, discovery_df: pd.DataFrame) -> None:
        discovery_df = self._get_discovery_latency_plot_df(discovery_df)

        if discovery_df.empty:
            logger.warning("No service discovery latency data to plot")
            return

        self._plot_discovery_latency_ecdf(discovery_df)
        self._plot_discovery_latency_heatmap(discovery_df)

    def _plot_discovery_latency_ecdf(
            self,
            discovery_df: pd.DataFrame,
    ) -> None:
        discovery_df = self._get_discovery_latency_plot_df(discovery_df)

        filter_value_popular = "popular"
        filter_value_rare = "rare"

        discovery_df_popular = discovery_df[
            discovery_df["kubernetes.pod_name"].astype(str).str.contains(filter_value_popular, na=False)
            ]

        discovery_df_rare = discovery_df[
            discovery_df["kubernetes.pod_name"].astype(str).str.contains(filter_value_rare, na=False)
        ]

        fig, ax = plt.subplots(figsize=(10, 6))
        sns.ecdfplot(
            data=discovery_df_popular,
            x="elapsedMs",
            ax=ax,
        )
        ax.set_title(f"Service Discovery Latency ({filter_value_popular})")
        ax.set_xlabel("Elapsed Time (ms)")
        ax.set_ylabel("Cumulative Share of Discoveries")
        ax.grid(True, alpha=0.3)

        plt.tight_layout()
        path = self._dump_analysis_path / "service_discovery_latency_ecdf_popular.png"
        fig.savefig(path, dpi=120)
        plt.close(fig)
        logger.info(f"Saved service discovery ECDF plot: {path}")

        fig, ax = plt.subplots(figsize=(10, 6))
        sns.ecdfplot(
            data=discovery_df_rare,
            x="elapsedMs",
            ax=ax,
        )
        ax.set_title(f"Service Discovery Latency ({filter_value_rare})")
        ax.set_xlabel("Elapsed Time (ms)")
        ax.set_ylabel("Cumulative Share of Discoveries")
        ax.grid(True, alpha=0.3)

        plt.tight_layout()
        path = self._dump_analysis_path / "service_discovery_latency_ecdf_rare.png"
        fig.savefig(path, dpi=120)
        plt.close(fig)
        logger.info(f"Saved service discovery ECDF plot: {path}")

    def _plot_discovery_latency_heatmap(self, discovery_df: pd.DataFrame) -> None:
        discovery_df = self._get_discovery_latency_plot_df(discovery_df)
        if discovery_df.empty:
            logger.warning("No service discovery latency data to plot")
            return

        heatmap_df = (
            discovery_df[["elapsedMs"]]
            .sort_values("elapsedMs")
            .reset_index(drop=True)
            .transpose()
        )

        fig_width = max(8, min(24, 0.12 * len(heatmap_df.columns)))
        fig_height = 2.5
        fig, ax = plt.subplots(figsize=(fig_width, fig_height))
        sns.heatmap(
            heatmap_df,
            cmap="viridis_r",
            cbar_kws={"label": "Elapsed Time (ms)"},
            xticklabels=len(heatmap_df.columns) <= 50,
            ax=ax,
        )
        ax.set_title("Service Discovery Latency by Event")
        ax.set_xlabel("Discovery Event (sorted by latency)")
        ax.set_ylabel("")
        ax.set_yticklabels(["Latency"], rotation=0)

        plt.tight_layout()
        path = self._dump_analysis_path / "service_discovery_latency_heatmap.png"
        fig.savefig(path, dpi=120)
        plt.close(fig)
        logger.info(f"Saved service discovery heatmap: {path}")
