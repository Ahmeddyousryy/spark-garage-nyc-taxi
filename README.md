# Spark + Garage: NYC Taxi Distributed Analytics

**Distributed Batch Processing and Performance Benchmarking using Apache Spark and S3-Compatible Object Storage**

This project implements a distributed batch analytics application over NYC Taxi trip data using Apache Spark and Garage object storage.

The main objective is to investigate how distributing computation affects performance under different dataset sizes, workload complexities, and computational resource allocations.

Three Spark configurations are evaluated to compare single-node execution against distributed execution with equivalent and increased hardware resources.

## Table of Contents

- [Project Objectives](#project-objectives)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Dataset](#dataset)
- [Experimental Configurations](#experimental-configurations)
- [Analytical Workloads](#analytical-workloads)
- [Dataset Scales](#dataset-scales)
- [Performance Metrics and Methodology](#performance-metrics-and-methodology)
- [Experimental Results](#experimental-results)
- [Key Findings](#key-findings)
- [Limitations](#limitations)
- [Future Work](#future-work)
- [Running the Project](#running-the-project)
- [Acknowledgements](#acknowledgements)

## Project Objectives

The project explores the following questions:

- Does distributed execution outperform single-node execution when both have the same computational resources?
- How does increasing CPU and memory resources affect Spark performance?
- Does workload complexity influence the benefits of distribution?
- How do dataset size and computational overhead affect execution time?

The experiments focus primarily on the **Volume** dimension of Big Data, with schema variability across datasets representing a secondary challenge.

## Architecture

The architecture separates data storage from computation:

- **Garage**: S3-compatible object storage used to persist NYC Taxi Parquet datasets.
- **Apache Spark**: Distributed processing engine responsible for executing analytical workloads.
- **Hadoop S3A Connector**: Enables Spark to access Garage through the S3 API.
- **Docker Compose**: Manages the infrastructure and resource allocation.

### Architecture Overview

```text
             NYC Taxi TLC Data
                     |
                     v
              Data Ingestion
                     |
                     v
          +----------------------+
          |   Garage Object      |
          |       Storage        |
          |   (S3-compatible)    |
          +----------------------+
                     |
                  S3A API
                     |
          +----------------------+
          |     Apache Spark     |
          |                      |
          |  C1: Single Node     |
          |  C2: 2 Workers       |
          |  C3: 3 Workers       |
          +----------------------+
                     |
                     v
          Analytical Workloads
                     |
                     v
             Benchmark Results
```

All Spark configurations access the same datasets stored in Garage.

## Technology Stack

| Technology | Purpose |
|---|---|
| Apache Spark 4.2.0 | Distributed batch processing |
| Garage 2.6.0 | S3-compatible object storage |
| Hadoop S3A | Storage connectivity |
| Docker & Docker Compose | Containerization and resource management |
| Python | Data processing and automation |
| Parquet | Columnar data storage |

## Dataset

The project uses historical trip records published by the New York City Taxi and Limousine Commission (NYC TLC).

The datasets are stored in Parquet format and organized by taxi type and reporting month.

**Data source:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

### Storage Layout

The data is organized in Garage using the following structure:

```text
ny-taxi-data/
└── bronze/
    ├── taxi_zone_lookup.csv
    ├── yellow/
    │   ├── 2019-01.parquet
    │   ├── 2019-02.parquet
    │   └── ...
    └── fhvhv/
        ├── ...
```

Spark accesses the datasets through S3A paths:

```text
s3a://ny-taxi-data/bronze/yellow/*.parquet
```

## Experimental Configurations

Three configurations are used to evaluate the effect of distribution and additional computational resources.

| Configuration | Deployment | Total CPUs | Total RAM |
|---|---|---|---|
| **C1** | Single node (`local[*]`) | 3 | 3 GB |
| **C2** | 1 Master + 2 Workers | 3 | 3 GB |
| **C3** | 1 Master + 3 Workers | 4 | 6 GB |

### Experimental Comparison

- **C1 vs C2**: Same total resources, used to evaluate the overhead of distributed execution.
- **C2 vs C3**: Additional CPU and memory resources, used to evaluate the impact of scaling the cluster.

> **Note:** All containers run on the same physical host. Therefore, the experiments evaluate resource-constrained distributed execution rather than a cluster of independent physical machines.

## Analytical Workloads

Two workloads with different computational characteristics are implemented.

### W1 — Simple Analytical Workload

**Operations:**

1. Read the Parquet datasets.
2. Filter invalid trip records.
3. Derive trip duration and fare-per-mile attributes.
4. Group records by pickup location.
5. Calculate analytical aggregates.

**Main computational characteristics:** Data scanning and filtering.

### W2 — Complex Analytical Workload

**Operations:**

1. Read and filter trip records.
2. Enrich records using pickup and drop-off zone lookup data.
3. Calculate total revenue.
4. Aggregate results by pickup and drop-off zone pairs.
5. Sort results by revenue.

**Main computational characteristics:** Joins, shuffling, aggregation, and sorting.

## Dataset Scales

Each workload is executed against three different dataset sizes.

| Scale | Input Size | Description |
|---|---|---|
| Small | ~0.5 GB | One month |
| Medium | ~4 GB | One year |
| Large | ~10 GB | Multiple years |

The same workload logic is maintained across configurations to ensure a consistent comparison.

## Performance Metrics and Methodology

The experiments evaluate performance using the following metrics:

- **Execution Time**: Total time required to complete each workload.
- **CPU Utilization**: Container-level CPU usage monitored through Docker Stats.
- **Memory Utilization**: Container-level memory consumption monitored through Docker Stats.
- **Spark Execution**: Stages, tasks, and shuffle operations inspected through the Spark UI.

The benchmark compares the same workloads and datasets under different Spark configurations.

- Execution time is reported as the **average of three runs**.
- Docker Compose resource limits are used to maintain consistent resource allocations across configurations.

## Experimental Results

The following table summarizes the measured execution times in **seconds**.

| Workload | Scale | C1 | C2 | C3 |
|---|---|---:|---:|---:|
| W1 | Small | 10 | 17 | 18 |
| W1 | Medium | 33 | 51 | 43 |
| W1 | Large | 60 | 94 | 61 |
| W2 | Small | 26 | 33 | 33 |
| W2 | Medium | 139 | 160 | 122 |
| W2 | Large | 253 | 405 | 239 |

## Key Findings

### 1. Distribution introduces overhead

C2 was slower than C1 in all experiments, despite having the same total CPU and memory resources. This indicates that distributed execution overhead can outweigh the benefits of parallelism under a fixed resource budget.

### 2. Additional resources can improve performance

C3 outperformed C1 and C2 for the medium and large W2 workloads, demonstrating the potential benefits of additional computational resources.

### 3. Workload complexity matters

The simple workload (W1) showed little to no benefit from additional resources, while the more complex workload (W2), involving joins and aggregations, benefited from C3.

### 4. Larger datasets do not automatically justify distribution

The performance improvement depends not only on input size but also on workload characteristics and available resources.

## Main Conclusion

> **Distribution pays off only when the computational work outweighs the overhead.**

## Limitations

The experiments have several limitations:

- All Spark containers run on a single physical machine.
- All configurations access the same Garage instance, which may influence storage performance.
- Only two analytical workloads and three dataset sizes are evaluated.
- Streaming workloads and failure recovery are outside the experimental scope.
- The results do not represent production-scale multi-machine deployments.

## Future Work

Potential extensions include:

- Investigating different Spark partitioning strategies.
- Evaluating the impact of Parquet file sizes and caching.
- Repeating the experiments on a real multi-machine or cloud cluster.
- Investigating Apache Iceberg as a table format on top of Garage.
- Exploring additional analytical workloads and larger datasets.

## Running the Project

The infrastructure is managed using Docker Compose.

The general workflow is:

1. Start the Garage object storage service.
2. Initialize the S3-compatible bucket.
3. Ingest the NYC TLC Parquet datasets into Garage.
4. Start the selected Spark configuration.
5. Execute the analytical workloads.
6. Collect execution times and resource utilization metrics.
7. Compare the benchmark results across configurations.

The Docker Compose configurations and project scripts are provided in the repository.

## Acknowledgements

Developed as part of the **Large-Scale Data Management** course, Academic Year 2026–2027, at **Sapienza University of Rome**.

**Course Professor:** Antonella Poggi
