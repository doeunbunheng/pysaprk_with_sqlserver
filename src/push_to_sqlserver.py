import os
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import config
from spark_session import get_spark

CSV_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "output", "sales_by_product.csv"))
TABLE_NAME = "dbo.SalesSummary"

def push_csv_to_sqlserver():
    spark = get_spark("push-to-sqlserver")
    try:
        df = spark.read.option("header", True).csv(CSV_PATH)
        print(f"Read {df.count()} rows from CSV:")
        df.show(truncate=False)

        df.write \
            .mode("overwrite") \
            .format("jdbc") \
            .option("url", config.jdbc_url()) \
            .option("dbtable", TABLE_NAME) \
            .option("user", config.SQL_USER) \
            .option("password", config.SQL_PASSWORD) \
            .option("driver", config.DRIVER_CLASS) \
            .save()

        print(f"\nSuccessfully wrote data to {TABLE_NAME} on SQL Server")
    finally:
        spark.stop()

if __name__ == "__main__":
    push_csv_to_sqlserver()
