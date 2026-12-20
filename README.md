# Spark + Garage: NYC Taxi Distributed Analytics

**Distributed Batch Processing and Performance Benchmarking using Apache Spark and S3-Compatible Object Storage**

This project implements a distributed batch analytics application over NYC Taxi trip data using **Apache Spark** and **Garage** object storage.

The main objective is to investigate how distributing computation affects performance under different dataset sizes, workload complexities, and computational resource allocations.

Three Spark configurations are evaluated to compare single-node execution against distributed execution with equivalent and increased hardware resources.

---

## Project Objectives

The project explores the following questions:

- Does distributed execution outperform single-node execution when both have the same computational resources?
- How does increasing CPU and memory resources affect Spark performance?
- Does workload complexity influence the benefits of distribution?
- How do dataset size and computational overhead affect execution time?

The experiments focus primarily on the **Volume** dimension of Big Data, with schema variability across datasets representing a secondary challenge.

## Architecture

The architecture separates data storage from computation:

- **Garage:** S3-compatible object storage used to persist NYC Taxi Parquet datasets.
- **Apache Spark:** Distributed processing engine responsible for executing analytical workloads.
- **Hadoop S3A Connector:** Enables Spark to access Garage through the S3 API.
- **Docker Compose:** Manages the infrastructure and resource allocation.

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
