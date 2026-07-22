"""
spark_session.py
----------------
Builds a SparkSession that already knows how to talk to SQL Server.

Two ways to supply the JDBC driver:
  1. Maven package (default)  -> Spark downloads it automatically (needs internet)
  2. Local .jar file          -> set MSSQL_JDBC_JAR in .env (works offline)
"""

import os
import sys

# Make the project root importable so "import config" works from anywhere.
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from pyspark.sql import SparkSession  # noqa: E402
import config  # noqa: E402


# On Windows, PySpark requires HADOOP_HOME to find winutils.exe.
if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
    candidates = ["C:\\hadoop", "C:\\hadoop-3.3.4"]
    for c in candidates:
        if os.path.exists(os.path.join(c, "bin", "winutils.exe")):
            os.environ["HADOOP_HOME"] = c
            break


def get_spark(app_name: str = "SQLServer-to-PySpark") -> SparkSession:
    builder = SparkSession.builder.appName(app_name)

    if config.MSSQL_JDBC_JAR:
        # Offline mode: use a local jar file.
        jar_path = os.path.abspath(config.MSSQL_JDBC_JAR)
        if not os.path.exists(jar_path):
            raise FileNotFoundError(
                f"MSSQL_JDBC_JAR points to a missing file:\n  {jar_path}\n"
                "Download the driver jar and fix the path in .env."
            )
        builder = builder.config("spark.jars", jar_path)
        print(f"[spark] using local driver jar: {jar_path}")
    else:
        # Online mode: let Spark fetch the driver from Maven Central.
        builder = builder.config("spark.jars.packages", config.MSSQL_JDBC_PACKAGE)
        print(f"[spark] using Maven package: {config.MSSQL_JDBC_PACKAGE}")

    hadoop_bin = os.path.join(os.environ.get("HADOOP_HOME", "C:\\hadoop"), "bin")
    if os.path.exists(os.path.join(hadoop_bin, "hadoop.dll")):
        builder = builder.config("spark.driver.extraJavaOptions", f"-Djava.library.path={hadoop_bin}")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # quieter output
    return spark
