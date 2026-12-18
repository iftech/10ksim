# Analysis

Everything that happens after a run: reading the node logs, scraping metrics, plotting, and
publishing to the DST dashboard.

Most of it runs by itself. An experiment that declares a `post_run_analysis` gets analysed
when it finishes, and the results land in its run folder. How that is wired, and how to add
it to an experiment, is in [POST_RUN_ANALYSIS.md](POST_RUN_ANALYSIS.md).

## What a run gets

For a `nimlibp2p` run (the scenario runs and `logos-messaging` are close to it):

```
analysis_data/
  summary/sent.csv, received.csv   # one row per publish and per delivery
  delivery_cross_check.json        # deliveries in the logs against the nodes' own counters
  latency.jpg
metrics/<metric>/<label>.csv       # one CSV per metric over the run's stable window
plots/bandwidth.jpg, memory.jpg, connections.jpg
```

- Delivery and latency come from the node logs in VictoriaLogs, over the window in
  `metadata.json`.
- Metrics come from VictoriaMetrics over the run's stable window, which starts a few minutes
  after the first message and ends just before the last.
- The log collector can drop lines. The cross-check compares the delivery count from the logs
  with `libp2p_gossipsub_received_total`, so a loss in the logs is not read as a loss in the
  network.

## Tools

All of them take run folders, the ones holding a `metadata.json`.

```shell
# Run the post-run analysis again, for example after the analysis failed or changed
uv run python -m src.analysis.rerun_post_run <run folder> [<run folder> ...]

# Publish runs to the DST dashboard. Needs DST_DASHBOARD_TOKEN; --dry-run prints what would be sent
uv run python -m src.analysis.publish_run <run folder> [<run folder> ...]

# Get a published run's metrics back into its folder
uv run python -m src.analysis.fetch_run <run folder> [<run folder> ...]

# Latency CDF and percentile table across runs
uv run python -m src.analysis.plotting.latency_plotter mplex=<run folder> quic=<run folder>
```

The lab drops logs and metrics after its retention period. Publishing a run keeps them on
the dashboard.

## Comparing runs

The scraped metrics are plain CSVs, so runs are compared by plotting their `metrics/`
folders together. `plot_run_metrics` draws the standard figures with one series per run:

```python
from pathlib import Path
from src.analysis.post_run.metrics import plot_run_metrics

plot_run_metrics(
    {"mplex": Path("<run>/metrics"), "quic": Path("<other run>/metrics")},
    Path("comparison"),
    xlabel="v2.5.0, 1000 nodes",
)
```

For anything else, build the plot yourself. A group is one legend entry, a `DataPath` one
position on the x axis, and a metric one subplot:

```python
from src.analysis.data.data_file_handler import DataPath
from src.analysis.plotting.config import PlotConfigBuilder
from src.analysis.plotting.metrics_plotter import MetricsPlotter

plot = (
    PlotConfigBuilder(name="bandwidth")
    .with_metric("libp2p-in")
    .with_metric("libp2p-out")
    .with_group("v2.4.0", DataPath(name="1000 nodes", path="<run>/metrics"))
    .with_group("v2.5.0", DataPath(name="1000 nodes", path="<other run>/metrics"))
    .build()
)
MetricsPlotter(configs=[plot]).create_plots()
```

`scrape.py` and `log_multi_analysis.py` at the repository root are older templates that
scrape and analyse several run folders in one go. They are edited before each use (the run
folders are a list in the file).

## Scraping by hand

`Nimlibp2pScrapeBuilder` builds the scrape for a run from its metadata, or for any time
range:

```python
from src.analysis.metrics.libp2p.scrape import Nimlibp2pScrapeBuilder
from src.analysis.metrics.scrapper import Scrapper

config = (
    Nimlibp2pScrapeBuilder()
    .with_exp(metadata)                  # or .with_interval(start, end, name)
    .with_dump_location("metrics")
    .with_libp2p_metrics()
    .build()
)
Scrapper(config=config).query_and_dump_metrics()
```

## Layout

```
post_run/            # per-experiment analysis, run when the experiment finishes
post_run_analysis.py # loads and runs an experiment's post_run_analysis
rerun_post_run.py, publish_run.py, fetch_run.py   # the tools above
mesh_analysis/       # log analysis: readers, tracers (log line parsers), analyzers
metrics/             # scrape configs and the VictoriaMetrics scraper
plotting/            # MetricsPlotter (box plots from scraped CSVs), latency plots
data/                # CSV and query-result handling
kad_dht_analysis.py, gossipsub_priority_queues_analysis.py   # standalone analyses
```
