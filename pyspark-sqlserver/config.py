"""
config.py
---------
Central place for all connection settings.

Values are read from environment variables (or a local .env file if
python-dotenv is installed). This keeps your password OUT of the code
and out of Git.

Copy .env.example -> .env and edit the values before running.
"""

import os

# Optionally load a local .env file if python-dotenv is installed.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    # python-dotenv not installed -> just use real environment variables.
    pass


# --- SQL Server connection settings -----------------------------------------
# When SQL Server runs on your own PC, the host is "localhost".
# If you use a NAMED instance (e.g. SQLEXPRESS) see the note in README.
SQL_HOST     = os.getenv("SQL_HOST", "localhost")
SQL_PORT     = os.getenv("SQL_PORT", "1433")
SQL_DATABASE = os.getenv("SQL_DATABASE", "SparkDemoDB")

# Authentication (SQL Server / "Mixed Mode" login).
SQL_USER     = os.getenv("SQL_USER", "vichnea")
SQL_PASSWORD = os.getenv("SQL_PASSWORD", "d$o5E%u2@132336BV")   # set this in .env

# --- JDBC driver ------------------------------------------------------------
# Maven coordinate: Spark will auto-download this on first run (needs internet).
# jre8  -> use if your Java is version 8
# jre11 -> use if your Java is version 11 or newer
MSSQL_JDBC_PACKAGE = os.getenv(
    "MSSQL_JDBC_PACKAGE",
    "com.microsoft.sqlserver:mssql-jdbc:13.4.0.jre11",
)

# Alternative: path to a manually downloaded .jar (offline).
# If set, this is used INSTEAD of the Maven package above.
MSSQL_JDBC_JAR = os.getenv("MSSQL_JDBC_JAR", "")  # e.g. jars/mssql-jdbc-13.4.0.jre11.jar

DRIVER_CLASS = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def jdbc_url() -> str:
    """Build the JDBC connection URL SQL Server understands."""
    return (
        f"jdbc:sqlserver://{SQL_HOST}:{SQL_PORT};"
        f"databaseName={SQL_DATABASE};"
        # Driver 12+ encrypts by default. On a local dev server without a
        # trusted certificate we must trust it, otherwise the handshake fails.
        "encrypt=true;"
        "trustServerCertificate=true;"
    )


def connection_properties() -> dict:
    """Common JDBC properties passed to Spark's reader."""
    return {
        "user": SQL_USER,
        "password": SQL_PASSWORD,
        "driver": DRIVER_CLASS,
    }
