# Mesh analysis

![Module Architecture](images/Diagram.png "Overview of the Mesh Analysis Module")

This module analyses the node logs of a run. It is split in layers so each can be swapped:

- **Readers** fetch the log lines: `VictoriaReader` from VictoriaLogs, `FileReader` from a
  folder of log files.
- **Tracers** (`readers/tracers/`) hold the patterns for the log lines of one project and
  turn the matches into dataframes.
- **Stacks** know how a deployment is laid out. `VaclabStackAnalysis` reads the pods of
  StatefulSets in the lab, in parallel.
- **Analyzers** are built from checks and decide what is computed: `Nimlibp2pAnalyzer`,
  `WakuAnalyzer`, `ConnManagerAnalyzer` and others.

## Usage

An analyzer gets a `DataPuller`, which is given the stack of the run: where to read, which
time window, which StatefulSets. In a post-run analysis the stack comes from the run's
`metadata.json`.

```python
stack = {
    "type": "vaclab",
    "reader": "victoria",
    "url": "https://vlselect.lab.vac.dev/select/logsql/query",
    "start_time": "2025-05-26T13:10:00",
    "end_time": "2025-05-26T13:15:00",
    "namespace": "zerotesting",
    "container_name": "pod-0",
    "stateful_sets": ["pod"],
    "nodes_per_statefulset": [50],
    "extra_fields": ["kubernetes.pod_name", "kubernetes.pod_node_name"],
}

results = (
    Nimlibp2pAnalyzer(dump_analysis_dir="analysis_data")
    .with_data_puller(DataPuller().with_kwargs(stack))
    .with_ss_check(stack["stateful_sets"], stack["nodes_per_statefulset"])
    .with_reliability_check(
        stateful_sets=["pod"],
        nodes_per_ss=[50],
        expected_num_peers=50,
        expected_num_messages=600,
    )
    .run()
)
```

`run()` returns one `AnalysisResult` per check, with a `status` (`passed`, `failed`,
`skipped` or `error`) and the check's details in `intermediates`.

To read log files from disk instead, use `DataPuller().with_local(<folder>)`.

How the analyzers are run after an experiment is in
[POST_RUN_ANALYSIS.md](../POST_RUN_ANALYSIS.md).
