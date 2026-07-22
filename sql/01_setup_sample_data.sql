/* ============================================================
   01_setup_sample_data.sql
   Run this ONCE in SSMS (New Query window) to create a small
   database + table that PySpark will read from.
   ============================================================ */

-- 1) Create a demo database (skip if it already exists)
IF DB_ID('SparkDemoDB') IS NULL
    CREATE DATABASE SparkDemoDB;
GO

USE SparkDemoDB;
GO

-- 2) Create a Sales table
IF OBJECT_ID('dbo.Sales', 'U') IS NOT NULL
    DROP TABLE dbo.Sales;
GO

CREATE TABLE dbo.Sales (
    id          INT           IDENTITY(1,1) PRIMARY KEY,
    product     NVARCHAR(50)  NOT NULL,
    region      NVARCHAR(50)  NOT NULL,
    amount      DECIMAL(10,2) NOT NULL,
    sale_date   DATE          NOT NULL
);
GO

-- 3) Insert sample rows
INSERT INTO dbo.Sales (product, region, amount, sale_date) VALUES
('Laptop',    'Phnom Penh',    1200.00, '2026-01-05'),
('Monitor',   'Siem Reap',      250.50, '2026-01-08'),
('Keyboard',  'Battambang',      45.00, '2026-01-11'),
('Laptop',    'Phnom Penh',    1150.00, '2026-01-15'),
('Mouse',     'Siem Reap',       20.00, '2026-01-18'),
('Monitor',   'Phnom Penh',     260.00, '2026-01-22'),
('Headset',   'Battambang',      80.00, '2026-01-25'),
('Laptop',    'Siem Reap',     1300.00, '2026-02-01'),
('Keyboard',  'Phnom Penh',      50.00, '2026-02-04'),
('Mouse',     'Battambang',      22.50, '2026-02-09'),
('Webcam',    'Phnom Penh',      95.00, '2026-02-12'),
('Monitor',   'Siem Reap',      245.00, '2026-02-15');
GO

-- 4) Quick check
SELECT COUNT(*) AS total_rows FROM dbo.Sales;
SELECT * FROM dbo.Sales ORDER BY id;
GO
