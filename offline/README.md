# Offline pipeline

This directory contains the original local/demo pipeline. It is separate from the
deployed path in `crawler/`, `spark/`, and `serving/`; its records use a different
schema and must not be sent to the production Kafka topics without conversion.

Run the local orchestrator from the repository root:

```powershell
python offline/run_all.py
```

Inputs and tracked example outputs live under `data/`. The crawlers write to
`offline/data/output/`; running the orchestrator may replace those sample files.
Tools under `tools/` can write to Kafka, HDFS, or Elasticsearch, so review their
arguments and target before running them.
