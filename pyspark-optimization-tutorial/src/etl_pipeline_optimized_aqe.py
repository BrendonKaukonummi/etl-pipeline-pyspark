from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)
from pyspark.sql.functions import (
    col,
    when,
    concat,
    lit,
    regexp_replace,
    coalesce,
    to_date,
    upper,
    current_date,
    year,
    month,
    sum as _sum,
    avg,
    count,
    min as _min,
    max as _max,
    countDistinct,
)
import logging

logger = logging.getLogger(__name__)


def create_spark_session_optimized(shuffle_partitions: int = 8):
    """Create Spark session with AQE enabled and tuned local shuffle partitions."""
    return (
        SparkSession.builder.appName("Grocery_ETL_Optimized")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .getOrCreate()
    )


def extract_sales_data(spark, input_path):
    """Read CSV files with explicit schema."""
    logger.info(f"Reading sales data from {input_path}")

    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("price", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("order_date", StringType(), True),
            StructField("region", StringType(), True),
        ]
    )

    return spark.read.csv(input_path, header=True, schema=schema)


def extract_all_data(spark):
    """Combine data from multiple sources."""
    online_orders = extract_sales_data(spark, "data/raw/online_orders.csv")
    store_orders = extract_sales_data(spark, "data/raw/store_orders.csv")
    mobile_orders = extract_sales_data(spark, "data/raw/mobile_orders.csv")

    all_orders = (
        online_orders.unionByName(store_orders).unionByName(mobile_orders)
    )
    logger.info("Combined data from all sources")
    return all_orders


def clean_customer_id(df):
    """Standardize customer IDs."""
    return (
        df.withColumn(
            "customer_id_cleaned",
            when(col("customer_id").startswith("CUST_"), col("customer_id"))
            .when(col("customer_id").rlike("^[0-9]+$"), concat(lit("CUST_"), col("customer_id")))
            .otherwise(col("customer_id")),
        )
        .drop("customer_id")
        .withColumnRenamed("customer_id_cleaned", "customer_id")
    )


def clean_price_column(df):
    """Clean and convert prices safely."""
    parsed_price = regexp_replace(col("price"), r"[^0-9.\-]", "").cast(DoubleType())
    return (
        df.withColumn(
            "unit_price",
            when(parsed_price.isNotNull(), parsed_price).otherwise(0.0),
        )
        .drop("price")
    )


def standardize_dates(df):
    """Parse dates in multiple formats."""
    parsed_date = coalesce(
        to_date(col("order_date"), "yyyy-MM-dd"),
        to_date(col("order_date"), "MM/dd/yyyy"),
        to_date(col("order_date"), "dd-MM-yyyy"),
    )
    return df.withColumn("order_date", parsed_date)


def remove_test_data(df):
    """Filter out invalid or test records early."""
    df_filtered = df.filter(
        ~(
            upper(col("customer_id")).contains("TEST")
            | upper(col("product_name")).contains("TEST")
            | col("customer_id").isNull()
            | col("order_id").isNull()
        )
    )
    logger.info("Removed test and invalid orders")
    return df_filtered


def handle_duplicates(df):
    """Remove duplicate orders by order_id."""
    df_deduped = df.dropDuplicates(["order_id"])
    logger.info("Removed duplicate orders")
    return df_deduped


def transform_orders(df):
    """Apply transformations in an efficient order."""
    logger.info("Starting data transformation...")

    df = remove_test_data(df)
    df = handle_duplicates(df)

    df = clean_customer_id(df)
    df = clean_price_column(df)
    df = standardize_dates(df)

    qty_col = (
        when(col("quantity").isNotNull(), col("quantity").cast(IntegerType()))
        .otherwise(1)
    )

    df = (
        df.withColumn("quantity", qty_col)
        .withColumn("total_amount", col("unit_price") * col("quantity"))
        .withColumn("processing_date", current_date())
        .withColumn("year", year(col("order_date")))
        .withColumn("month", month(col("order_date")))
    )

    logger.info("Transformation complete")
    return df


def create_metrics(df):
    """Build product-region metrics DataFrame without forcing an extra count()."""
    logger.info("Creating product metrics...")
    return df.groupBy("product_name", "region").agg(
        count("*").alias("order_count"),
        _sum("total_amount").alias("total_revenue"),
        avg("unit_price").alias("avg_price"),
        _sum("quantity").alias("total_quantity"),
    )


def load_to_parquet(df, output_path, num_partitions: int = 1):
    """Write DataFrame to Parquet."""
    logger.info(f"Writing data to {output_path}")
    target_df = df.coalesce(num_partitions) if num_partitions == 1 else df.repartition(num_partitions)
    target_df.write.mode("overwrite").parquet(output_path)
    logger.info(f"Successfully wrote data to {output_path}")


def create_summary_report(df):
    """Compute summary statistics in a single aggregation."""
    logger.info("Generating summary report...")
    stats = df.agg(
        count("*").alias("total_orders"),
        countDistinct("customer_id").alias("unique_customers"),
        countDistinct("product_name").alias("unique_products"),
        _sum("total_amount").alias("total_revenue"),
        _min("order_date").alias("earliest_date"),
        _max("order_date").alias("latest_date"),
        countDistinct("region").alias("regions"),
    ).collect()[0]

    summary = {
        "total_orders": stats["total_orders"],
        "unique_customers": stats["unique_customers"],
        "unique_products": stats["unique_products"],
        "total_revenue": stats["total_revenue"],
        "date_range": f"{stats['earliest_date']} to {stats['latest_date']}",
        "regions": stats["regions"],
    }

    logger.info("\n========================= ETL Summary Report =========================")
    for key, value in summary.items():
        logger.info(f"{key}: {value}")
    logger.info("")
    return summary