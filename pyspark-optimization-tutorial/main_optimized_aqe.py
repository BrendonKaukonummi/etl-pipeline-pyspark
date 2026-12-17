from datetime import datetime
import logging
import sys

from src.etl_pipeline_optimized_aqe import (
    create_spark_session_optimized,
    extract_all_data,
    transform_orders,
    create_metrics,
    load_to_parquet,
    create_summary_report,
)


def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )
    return logging.getLogger(__name__)


def main():
    logger = setup_logging()
    logger.info("Starting Grocery ETL Pipeline - Optimized Version")
    start_time = datetime.now()

    spark = None
    clean_df = None

    try:
        spark = create_spark_session_optimized(shuffle_partitions=8)
        logger.info("Spark session created")

        raw_df = extract_all_data(spark)
        logger.info("Extracted raw data from all sources")

        clean_df = transform_orders(raw_df).cache()
        clean_count = clean_df.count()
        logger.info(f"Transformation complete: {clean_count} clean records")

        metrics_df = create_metrics(clean_df)
        metrics_count = metrics_df.count()
        logger.info(f"Generated {metrics_count} metric records")

        output_path = "data/processed/orders"
        metrics_path = "data/processed/metrics"

        load_to_parquet(clean_df, output_path, num_partitions=1)
        load_to_parquet(metrics_df, metrics_path, num_partitions=1)

        create_summary_report(clean_df)

        runtime = (datetime.now() - start_time).total_seconds()
        logger.info(f"Pipeline completed in {runtime:.2f} seconds")

        logger.info("Spark UI available at http://localhost:4040")
        logger.info("Press Enter when done exploring (Ctrl+C to skip)...")
        try:
            input()
        except (KeyboardInterrupt, EOFError):
            pass

    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")
        raise

    finally:
        if clean_df is not None:
            try:
                clean_df.unpersist()
            except Exception:
                pass
        if spark is not None:
            spark.stop()
            logger.info("Spark session closed")


if __name__ == "__main__":
    main()