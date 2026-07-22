"""
extract_data.py
---------------
Extract data from SQL Server into PySpark, transform it, and save the result.

Demonstrates the three common read patterns:
  1. Read a whole table
  2. Read the result of a custom SQL query (push work to the server)
  3. Read in parallel with a partitioned read (faster for big tables)

Then it does a small aggregation and writes the output to CSV + Parquet.

Usage (from the project root):
    python src/extract_data.py
"""

import os

from pyspark.sql import functions as F

from spark_session import get_spark
import config

OUTPUT_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "output")
)


def read_full_table(spark):
    """Pattern 1: pull an entire table."""
    print("\n=== Pattern 1: read the full dbo.Sales table ===")
    df = (
        spark.read
        .format("jdbc")
        .option("url", config.jdbc_url())
        .option("dbtable", "dbo.Sales")
        .options(**config.connection_properties())
        .load()
    )
    print(f"Rows read: {df.count()}")
    df.show(truncate=False)
    return df


def read_with_query(spark):
    """Pattern 2: let SQL Server do the filtering/aggregation first."""
    print("\n=== Pattern 2: read the result of a custom query ===")
    query = """
        SELECT region,
               COUNT(*)      AS num_sales,
               SUM(amount)   AS total_amount
        FROM dbo.Sales
        GROUP BY region
    """
    # SQL Server needs the query wrapped as a derived table with an alias.
    df = (
        spark.read
        .format("jdbc")
        .option("url", config.jdbc_url())
        .option("query", query)
        .options(**config.connection_properties())
        .load()
    )
    df.show(truncate=False)
    return df


def read_partitioned(spark):
    """Pattern 3: parallel read. Spark opens several connections at once,
    each grabbing a slice of the rows based on a numeric column.
    This is what makes Spark fast on large tables."""
    print("\n=== Pattern 3: partitioned (parallel) read ===")
    df = (
        spark.read
        .format("jdbc")
        .option("url", config.jdbc_url())
        .option("dbtable", "dbo.Sales")
        .option("partitionColumn", "id")   # must be numeric / date
        .option("lowerBound", "1")         # min id (approx is fine)
        .option("upperBound", "12")        # max id (approx is fine)
        .option("numPartitions", "4")      # 4 parallel connections
        .options(**config.connection_properties())
        .load()
    )
    print(f"Number of partitions: {df.rdd.getNumPartitions()}")
    print(f"Rows read: {df.count()}")
    return df


def transform_and_save(df):
    """Do a little Spark-side transformation, then write the output."""
    print("\n=== Transform in Spark + write output ===")
    result = (
        df.groupBy("product")
        .agg(
            F.count("*").alias("num_sales"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
        )
        .orderBy(F.desc("total_amount"))
    )
    result.show(truncate=False)

    csv_path = os.path.join(OUTPUT_DIR, "sales_by_product.csv")
    parquet_path = os.path.join(OUTPUT_DIR, "sales_by_product.parquet")

    # Use Python to write (avoids native Hadoop dependency on Windows)
    import csv
    rows = result.collect()
    columns = result.columns
    with open(csv_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow(row)

    print(f"\nSaved CSV -> {csv_path}")


def main() -> None:
    spark = get_spark("extract-sales")
    try:
        sales = read_full_table(spark)
        read_with_query(spark)
        read_partitioned(spark)
        transform_and_save(sales)
        print("\nDone. Check the output/ folder.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
