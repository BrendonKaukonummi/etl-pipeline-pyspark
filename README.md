# Building an ETL Pipeline with PySpark, Docker and Spark UI

This project combines two [Dataquest](https://www.dataquest.io) tutorials:
1. [Building Your First Real ETL Pipeline with PySpark](https://github.com/dataquestio/tutorials/blob/main/pyspark-etl-tutorial)
2. [PySpark Performance Tuning and Optimization](https://github.com/dataquestio/tutorials/tree/main/pyspark-optimization-tutorial)

Both tutorials are part of Dataquest's Data Engineer Career Path.

## Workflow

**Part 1**: Building an ETL pipeline that:
- Reads messy CSV data from multiple sources (online orders, store orders, mobile orders)
- Handles real data quality issues: inconsistent formats, test data, duplicates
- Cleans and standardizes customer IDs, prices, and dates
- Outputs clean CSV files ready for analysis
- Includes logging, error handling, and data quality checks

**Part 2**: Optimizing the pipeline using Spark's built-in tools to:
- Run everything in Docker with Spark's native parquet writers
- Diagnose problems and bottlenecks using the Spark UI
- Eliminate redundant operations, filter early, reduce the number of partitions
- Compute multiple aggregations in one pass
- Cache frequently-used DataFrames

**Part 3**: Further optimizations:
- Enabling Adaptive Query Execution (AQE) to handle optimizations like dynamic partition coalescing

## Spark UI

The Stages tab displays a summary page that shows the current state of all stages of all jobs in the Spark application:

![Spark UI Stages](https://github.com/BrendonKaukonummi/etl-pipeline-pyspark/blob/main/pyspark-optimization-tutorial/Screenshot%202026-12-17%20194915.png)

SQL Plan Visualization:

![Spark UI Stages](https://github.com/BrendonKaukonummi/etl-pipeline-pyspark/blob/main/pyspark-optimization-tutorial/Screenshot%202026-12-17%20194729.png)

Final pipeline results:

![Pipeline results](https://github.com/BrendonKaukonummi/etl-pipeline-pyspark/blob/main/pyspark-optimization-tutorial/Screenshot%202026-12-17%20202301.png)

With these optimizations the pipeline runs approximately 80% faster. The baseline ETL pipeline code can take up to 47 seconds to complete, while the optimized AQE pipeline only takes approximately 9 seconds.

These optimizations scale: With 75,000 records instead of 75, the improvements would be even clearer.

## Setup

### Prerequisites
- Python 3.8+
- Java 11 or 17 (17 recommended for Spark)

### Installation

1. Clone this repository:
   ```bash
   git clone https://github.com/BrendonKaukonummi/etl-pipeline-pyspark.git
   cd pyspark-optimization-tutorial
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Start your Docker container with port access:
   ```bash
   docker compose run --rm --service-ports lab
   ```

4. Inside the container, run:
   ```bash
   python main_optimized_aqe.py
   ```

## What Was Learned

- **Professional ETL patterns**: Separate extract, transform, load functions
- **Defensive data reading**: Explicit schemas and error handling
- **Real-world transformations**: Cleaning messy strings, standardizing formats
- **Data quality**: Flagging suspicious values, removing test data
- **Production practices**: Logging, validation checks, summary reports
- **Diagnose performance problems**: The Spark UI shows exactly where time is being spent
- **When and how to optimize**: Removing unnecessary work first, fixing incorrect partition counts, caching strategically
- **Understand the tradeoffs**: Different situations need different techniques
- **Adaptive Query Execution (AQE)**: Useful optimization technique that should be enabled
