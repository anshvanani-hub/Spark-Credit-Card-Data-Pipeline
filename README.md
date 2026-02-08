<div align="center">

# Spark Credit Card Data Pipeline

### Distributed ETL Pipeline for Financial Transaction Processing

[![Python](https://img.shields.io/badge/Python-3.8+-blue.svg)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.0+-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Enabled-00ADD8.svg)](https://delta.io/)
[![Parquet](https://img.shields.io/badge/Storage-Parquet-brightgreen.svg)](https://parquet.apache.org/)

</div>

---

## Overview

An **end-to-end data engineering pipeline** built with PySpark that processes large-scale credit card transaction data. Demonstrates production-style ETL architecture, transforming raw financial events into analytics-ready datasets for business intelligence.

**Key Capabilities:**
- Distributed data processing with PySpark across multiple nodes
- Layered data architecture (Raw → Processed → Analytics)
- Cloud-native storage with Parquet and Delta Lake
- Incremental batch processing for scalability
- Business-ready aggregations and metrics

---

## Problem & Solution

**Problem:** Financial institutions need scalable pipelines to process millions of daily transactions, ensure data quality, and deliver fast analytics.

**Solution:** A distributed Spark pipeline that ingests raw transactions, enriches them with merchant metadata, and produces aggregated business metrics for BI dashboards.

---

## Technology Stack

<div align="center">

![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=databricks&logoColor=white)
![Parquet](https://img.shields.io/badge/Parquet-50ABF1?style=for-the-badge&logo=apache&logoColor=white)

</div>

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Processing Engine** | PySpark | Distributed data processing |
| **Query Engine** | Spark SQL | Transformations and aggregations |
| **Storage Format** | Parquet | Columnar storage for analytics |
| **Data Versioning** | Delta Lake | ACID transactions |
| **Architecture** | S3-style Paths | Cloud object storage patterns |

---

## How It Works

```
Synthetic Data Generation → Raw Storage (Parquet) → Spark Processing
     ↓
Enrichment & Joins → Analytics Aggregations → BI-Ready Tables
```

**Pipeline Layers:**
1. **Raw Layer**: Unprocessed transaction and merchant data
2. **Processed Layer**: Cleaned and consolidated datasets with joins
3. **Analytics Layer**: Pre-aggregated metrics for reporting

---

## Project Structure

```
spark-credit-card-pipeline/
├── data_generation/
│   ├── data_generator_merchants.ipynb
│   ├── data_generator_transactions.ipynb
│   └── data_generator_marketing_campaigns.ipynb
├── ingestion/
│   └── load_credit_card_transactions.ipynb
├── processing/
│   └── load_consolidated_credit_card_merchant_trx.ipynb
├── analytics/
│   └── load_credit_card_sales_summary_mc.ipynb
└── delta_lake/
    └── 01_hello_world_s3_delta.ipynb
```

---

## Installation

### Prerequisites
- Python 3.8+
- Apache Spark 3.0+ or Databricks

### Setup

```bash
# Clone repository
git clone https://github.com/yourusername/spark-credit-card-pipeline.git
cd spark-credit-card-pipeline

# Install dependencies
pip install pyspark==3.4.0 delta-spark pandas jupyter

# Launch Jupyter
jupyter notebook
```

---

## Usage

### Execution Order

1. **Generate Data**: Run `data_generator_*.ipynb` notebooks
2. **Ingest Raw Data**: Run `load_credit_card_transactions.ipynb`
3. **Process & Consolidate**: Run `load_consolidated_credit_card_merchant_trx.ipynb`
4. **Create Analytics**: Run `load_credit_card_sales_summary_mc.ipynb`

Each notebook is modular and re-runnable for incremental processing.

### Sample Code

```python
from pyspark.sql import SparkSession

# Initialize Spark session
spark = SparkSession.builder \
    .appName("CreditCardPipeline") \
    .getOrCreate()

# Read raw transactions
transactions = spark.read.parquet("data/raw/transactions/")

# Join with merchant data
merchants = spark.read.parquet("data/raw/merchants/")
enriched = transactions.join(merchants, "merchant_id")

# Aggregate sales by merchant
sales_summary = enriched.groupBy("merchant_id", "category") \
    .agg(
        sum("amount").alias("total_sales"),
        count("*").alias("transaction_count")
    )

# Write to analytics layer
sales_summary.write.mode("overwrite").parquet("data/analytics/sales_summary/")
```

---

## Key Features

| Feature | Description |
|---------|-------------|
| **Distributed Processing** | Scales to millions of records across Spark cluster |
| **Layered Architecture** | Bronze/Silver/Gold data modeling pattern |
| **Incremental Loads** | Batch processing with partitioned storage |
| **Data Quality** | Validation and filtering rules |
| **Cloud-Native** | S3-style paths and Parquet columnar storage |
| **ACID Support** | Delta Lake for reliable transactions |

---

## Business Insights Generated

- **Total sales by merchant and category**
- **Transaction volume trends over time**
- **Marketing campaign ROI analysis**
- **Geographic spending patterns**
- **High-performing merchant segments**

**Output Format:** Parquet tables ready for BI tools (Tableau, Power BI, Looker)

---

## Pipeline Components

### 1. Data Generation
Generates realistic synthetic datasets for merchants, transactions, and campaigns with real-world distributions.

### 2. Raw Ingestion
Writes data to Parquet format with S3-style partitioning for efficient querying.

### 3. Processing
Joins transaction data with merchant metadata, applies quality rules, and produces clean datasets.

### 4. Analytics
Creates aggregated business metrics including sales summaries and campaign performance.

### 5. Delta Lake
Demonstrates ACID transactions, time travel, and versioned data storage.

---

## Future Enhancements

- [ ] Real-time streaming with Spark Structured Streaming
- [ ] AWS S3 / Azure Data Lake integration
- [ ] Airflow orchestration for scheduling
- [ ] Data quality framework (Great Expectations)
- [ ] ML feature engineering pipeline
- [ ] BI dashboard integration

---

## Technical Highlights

**Demonstrated Skills:**
- Large-scale distributed data processing
- ETL/ELT pipeline architecture
- Data modeling for analytics (dimensional modeling)
- Cloud storage patterns
- Batch processing and incremental loads
- Business intelligence preparation

---

## License

MIT License - Open source and available for use.

---

## Acknowledgments

Inspired by real-world financial data engineering pipelines. Built with Apache Spark and Delta Lake.

---

<div align="center">

**Built with PySpark and Delta Lake**

</div>
