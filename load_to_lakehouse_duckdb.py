# load_to_lakehouse_duckdb.py
import duckdb
import pandas as pd
from typing import Dict
from config import DUCKDB_PATH, S3_CONFIG

def setup_duckdb():
    """Khởi tạo DuckDB và thiết lập S3/object storage"""
    conn = duckdb.connect(DUCKDB_PATH)
    
    # Cài đặt và load extensions
    conn.execute("INSTALL httpfs;")
    conn.execute("LOAD httpfs;")
    conn.execute("INSTALL iceberg;")
    conn.execute("LOAD iceberg;")
    
    # Cấu hình S3/MinIO
    conn.execute(f"""
        SET s3_endpoint='{S3_CONFIG['endpoint']}';
        SET s3_access_key_id='{S3_CONFIG['access_key']}';
        SET s3_secret_access_key='{S3_CONFIG['secret_key']}';
        SET s3_region='{S3_CONFIG['region']}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    
    return conn

def create_star_schema_tables(conn: duckdb.DuckDBPyConnection):
    """Tạo các bảng star schema trong DuckDB"""
    
    # Dimension tables
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_date (
            date_key INTEGER PRIMARY KEY,
            full_date DATE,
            year INTEGER,
            quarter INTEGER,
            month INTEGER,
            day INTEGER,
            day_of_week INTEGER,
            is_weekend INTEGER
        )
    """)
    
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_customers (
            customer_key INTEGER PRIMARY KEY,
            customerNumber INTEGER,
            customer_name VARCHAR,
            city VARCHAR,
            state VARCHAR,
            country VARCHAR,
            creditLimit DECIMAL(10,2)
        )
    """)
    
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_products (
            product_key INTEGER PRIMARY KEY,
            productCode VARCHAR,
            productName VARCHAR,
            productLine VARCHAR,
            productVendor VARCHAR,
            MSRP DECIMAL(10,2)
        )
    """)
    
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_employees (
            employee_key INTEGER PRIMARY KEY,
            employeeNumber INTEGER,
            firstName VARCHAR,
            lastName VARCHAR,
            jobTitle VARCHAR,
            office_city VARCHAR,
            office_country VARCHAR
        )
    """)
    
    # Fact table
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fact_sales (
            sale_id VARCHAR PRIMARY KEY,
            date_key INTEGER,
            customer_key INTEGER,
            product_key INTEGER,
            employee_key INTEGER,
            quantityOrdered INTEGER,
            priceEach DECIMAL(10,2),
            total_amount DECIMAL(12,2),
            FOREIGN KEY (date_key) REFERENCES dim_date(date_key),
            FOREIGN KEY (customer_key) REFERENCES dim_customers(customer_key),
            FOREIGN KEY (product_key) REFERENCES dim_products(product_key),
            FOREIGN KEY (employee_key) REFERENCES dim_employees(employee_key)
        )
    """)

def load_dataframes_to_duckdb(conn: duckdb.DuckDBPyConnection, dataframes: Dict[str, pd.DataFrame]):
    """Load dữ liệu từ DataFrame vào DuckDB tables"""
    
    # Load dim_date
    conn.execute("DELETE FROM dim_date")
    conn.execute("INSERT INTO dim_date SELECT * FROM dataframes['dim_date']")
    
    # Load dim_customers
    conn.execute("DELETE FROM dim_customers")
    conn.execute("INSERT INTO dim_customers SELECT * FROM dataframes['dim_customers']")
    
    # Load dim_products
    conn.execute("DELETE FROM dim_products")
    conn.execute("INSERT INTO dim_products SELECT * FROM dataframes['dim_products']")
    
    # Load dim_employees
    conn.execute("DELETE FROM dim_employees")
    conn.execute("INSERT INTO dim_employees SELECT * FROM dataframes['dim_employees']")
    
    # Load fact_sales
    conn.execute("DELETE FROM fact_sales")
    conn.execute("INSERT INTO fact_sales SELECT * FROM dataframes['fact_sales']")
    
    print("✅ Đã load thành công dữ liệu vào DuckDB Lakehouse")