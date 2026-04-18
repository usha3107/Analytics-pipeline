# Hadoop-Based Batch Analytics Pipeline for Call Detail Records

This project implements a fully containerized, robust big data processing pipeline for simulated Call Detail Records (CDRs), utilizing Apache Hadoop, Apache Spark, and Apache Airflow.

## Components

The system provides the following components strictly conforming to data-engineering best practices:
1. **Data Generator**: Automatically simulates 2+ million telecommunication call detail records. A skew algorithm guarantees a "Whale Caller" produces at least 10% of the dataset, challenging the pipeline's handling of unbalanced data distributions.
2. **PySpark Batch Processing**: Four discrete PySpark jobs executing inside a Spark Master-Worker architecture, reading from and outputting localized tracking records for queries:
   - `top_callers.py`: Top 100 callers dynamically derived by highest spend sums.
   - `tower_heatmap.py`: Hour-by-hour cross-referenced volume usage statistics across individual cell-towers.
   - `anomalous_calls.py`: A pipeline utilizing Spark RDD transformations to apply a custom, mathematically stable deterministic hashing partitioner. Ensures stateful bounds checks to filter values outside 3 standard deviations (+3σ) per user gracefully.
   - `revenue_recon.py`: Single-value gross aggregator reporting overall throughput financial scale.
3. **Airflow Orchestration**: Maps logical user-strings efficiently directly down to parallelized DAG nodes executing SparkSubmit operators cleanly inside of Python environments.

## Directory Structure

```
project-root/
├── docker-compose.yml     # Container services config (Namenode, Spark, Airflow)
├── run_pipeline.sh        # Main operational interface wrapper for users
├── README.md              # Project documentation
├── data/                  
│   └── generate_records.sh # Source python simulator logically bound to the data node
├── jobs/                  # Primary PySpark ETL executable scripts
│   ├── top_callers.py
│   ├── tower_heatmap.py
│   ├── anomalous_calls.py
│   └── revenue_recon.py
├── dags/                  # Async Triggering logic scripts for Airflow backend
│   ├── top_callers_dag.py
│   ├── tower_heatmap_dag.py
│   ├── anomalous_calls_dag.py
│   └── revenue_recon_dag.py
└── output/                # Mapped node for generated artifacts (+ MANIFEST.json) files
```

## Setup & Running Guide

### 1. Initialize Distributed Infrastructure
Build the docker cluster natively on your terminal using:
```bash
docker-compose up -d --build
```
This prepares Hadoop dependencies implicitly and launches Spark + Airflow web servers. Please allow 1-2 minutes for complete deployment so that Airflow completes health checks recursively on the background Data Generation.

### 2. Triggering Individual Analytical DAGs
Once running, execute targeted map-reduce actions simply utilizing the bash runner. Accepted logic operations: `top_callers`, `tower_heatmap`, `anomalous_calls`, `revenue_recon`.

```bash
./run_pipeline.sh top_callers
./run_pipeline.sh anomalous_calls
```

### 3. Review Generated Artifacts
Navigate into the dynamically created runtime directories within `./output/` to inspect job results and view the synthesized standard validation wrapper `_MANIFEST.json`.
