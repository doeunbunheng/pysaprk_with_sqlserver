"""
test_connection.py
------------------
Smallest possible test: connect to SQL Server and read one row.
Run this FIRST to confirm your setup works before touching extract_data.py.

Usage (from the project root):
    python src/test_connection.py
"""

from spark_session import get_spark
import config


def main() -> None:
    spark = get_spark("connection-test")

    print("\n[test] connecting to:", config.jdbc_url())

    # A tiny query so we don't pull the whole table just to test.
    probe = "(SELECT TOP 1 * FROM dbo.Sales) AS t"

    try:
        df = (
            spark.read
            .format("jdbc")
            .option("url", config.jdbc_url())
            .option("dbtable", probe)
            .options(**config.connection_properties())
            .load()
        )
        print("\n[test] SUCCESS - connection works. Sample row:")
        df.show(truncate=False)
        df.printSchema()
    except Exception as exc:  # noqa: BLE001
        print("\n[test] FAILED - see the error below and the README troubleshooting table.")
        print(f"       {type(exc).__name__}: {exc}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
