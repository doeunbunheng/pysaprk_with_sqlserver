# pyspark_sqlserver
# SQL Server → PySpark: Extract Data

A tiny, complete project showing how to connect **PySpark** to a **SQL Server**
database (the engine behind SSMS) and pull data out of it.

> **Important idea:** PySpark does **not** connect to SSMS. SSMS is just a GUI.
> PySpark connects to the **SQL Server database engine** underneath it, using a
> **JDBC driver** (a small `.jar` that speaks SQL Server's network protocol).

```
┌──────────┐        JDBC driver         ┌──────────────────┐
│ PySpark  │  ───────────────────────▶  │   SQL Server     │
│ (Python) │   jdbc:sqlserver://...     │  engine (:1433)  │
└──────────┘                            └──────────────────┘
                                          ▲ you browse this
                                          │ with SSMS 22
```

---

## Project layout

```
pyspark-sqlserver/
├── README.md                    ← you are here
├── requirements.txt
├── .env.example                 ← copy to .env, put your password here
├── .gitignore
├── config.py                    ← connection settings (reads .env)
├── sql/
│   └── 01_setup_sample_data.sql ← run once in SSMS to create demo data
├── src/
│   ├── spark_session.py         ← builds Spark with the driver attached
│   ├── test_connection.py       ← run FIRST: reads 1 row to test the pipe
│   └── extract_data.py          ← main: full read + query + parallel read
├── jars/                        ← (offline mode) put the driver .jar here
└── output/                      ← results get written here
```

---

## Prerequisites

| Tool | Notes |
|------|-------|
| SQL Server (Express/Developer) | The engine. SSMS 22 connects to it. |
| SSMS 22 | To run the setup SQL and check data. |
| Java 8 or 11 (JDK) | PySpark 3.3.0 needs Java 8 or 11. Check: `java -version` |
| Python 3.10 | Your usual venv is fine. |

> On your Windows setup, make sure `JAVA_HOME` uses **dots** in the version path
> (e.g. `...\jdk-11.0.20`), not plus signs — the same gotcha you hit with Kafka.

---

## Step 1 — Turn on TCP/IP in SQL Server (one time)

By default SQL Server Express does **not** accept network (JDBC) connections.
Fix it in **SQL Server Configuration Manager**:

1. Open **SQL Server Configuration Manager**.
2. `SQL Server Network Configuration` → `Protocols for MSSQLSERVER`
   (or `Protocols for SQLEXPRESS` if you installed Express).
3. Right-click **TCP/IP** → **Enable**.
4. Double-click **TCP/IP** → tab **IP Addresses** → scroll to **IPAll** →
   set **TCP Port** = `1433` → clear **TCP Dynamic Ports** (leave it empty).
5. `SQL Server Services` → right-click **SQL Server (MSSQLSERVER)** → **Restart**.

---

## Step 2 — Enable SQL Server (Mixed Mode) authentication

JDBC connects most easily with a username + password. In **SSMS**:

1. Connect to your server → right-click the **server name** at the top →
   **Properties** → **Security** page.
2. Choose **SQL Server and Windows Authentication mode** → OK.
3. Expand `Security` → `Logins` → right-click **sa** → **Properties**:
   - **General**: set a strong password (e.g. `YourStrong!Passw0rd`).
   - **Status**: Login = **Enabled**.
4. Restart the SQL Server service again (Configuration Manager → Restart).

> You can create your own login instead of `sa` if you prefer — just use those
> credentials in `.env`.

---

## Step 3 — Create the sample data

In **SSMS 22**: open `sql/01_setup_sample_data.sql`, press **Execute** (F5).
This creates the `SparkDemoDB` database and a `dbo.Sales` table with 12 rows.

---

## Step 4 — Set up Python

From a terminal in the project root (Git Bash is fine):

```bash
python -m venv .venv
source .venv/Scripts/activate      # Windows Git Bash
# .venv\Scripts\activate           # Windows CMD/PowerShell

pip install -r requirements.txt
```

Then create your `.env` from the template and edit the password:

```bash
cp .env.example .env
# open .env and set SQL_PASSWORD (and SQL_USER if not "sa")
```

---

## Step 5 — Test the connection

```bash
python src/test_connection.py
```

On first run Spark downloads the JDBC driver from Maven (needs internet), then
prints one row from `dbo.Sales`. If you see a sample row → **it works.** 🎉

---

## Step 6 — Extract the data

```bash
python src/extract_data.py
```

This runs the three read patterns and writes results to `output/`:

1. **Full table read** — pulls all of `dbo.Sales`.
2. **Query read** — sends a `GROUP BY` to SQL Server and gets back the summary
   (efficient: the server does the heavy lifting).
3. **Partitioned read** — opens 4 connections in parallel; this is the pattern
   that makes Spark fast on large tables.

Output: `output/sales_by_product_csv/` and `output/sales_by_product_parquet/`.

---

## Offline (no internet) option

If the machine has no internet, download the driver jar once and use it directly:

1. Get **mssql-jdbc-13.4.0.jre11.jar** (use `jre8` if your Java is 8) from the
   Microsoft JDBC Driver download page or Maven Central.
2. Drop it into the `jars/` folder.
3. In `.env`, comment out `MSSQL_JDBC_PACKAGE` and set:
   ```
   MSSQL_JDBC_JAR=jars/mssql-jdbc-13.4.0.jre11.jar
   ```

---

## Troubleshooting

| Error message | Cause & fix |
|---------------|-------------|
| `The TCP/IP connection to the host ... has failed` | TCP/IP not enabled or wrong port. Redo **Step 1**, confirm port `1433`, restart the service. |
| `Login failed for user 'sa'` | Mixed Mode not on, `sa` disabled, or wrong password. Redo **Step 2**. |
| `The driver could not establish a secure connection ... certificate` | Missing `trustServerCertificate=true`. It's already in `config.py`'s URL — make sure you didn't edit that out. |
| `ClassNotFoundException: com.microsoft.sqlserver.jdbc.SQLServerDriver` | Driver not loaded. Check internet for the Maven package, or use the offline jar option. |
| `UnsupportedClassVersionError` / jar won't load | Wrong jar for your Java. Use `jre8` jar for Java 8, `jre11` for Java 11+. |
| Named instance (e.g. `PC\SQLEXPRESS`) won't connect on 1433 | Either set a static port (Step 1) and use `localhost:1433`, or start the **SQL Server Browser** service and set `SQL_HOST=localhost\SQLEXPRESS` with no port. Static port is simpler. |
| `Py4JJavaError` mentioning `winutils` | Windows Hadoop stub missing. Install `winutils.exe` for Hadoop and set `HADOOP_HOME`, or ignore if only reading (writes may warn). |

---

## How the JDBC read works (the one line that matters)

```python
df = (spark.read.format("jdbc")
      .option("url", "jdbc:sqlserver://localhost:1433;databaseName=SparkDemoDB;encrypt=true;trustServerCertificate=true")
      .option("dbtable", "dbo.Sales")     # or .option("query", "SELECT ...")
      .option("user", "sa")
      .option("password", "***")
      .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
      .load())
```

Everything else in this project is convenience around that.
