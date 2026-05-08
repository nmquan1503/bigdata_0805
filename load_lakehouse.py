# load_lakehouse.py
import duckdb
import pandas as pd
import boto3
from config import S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET, S3_PREFIX

def create_minio_bucket_if_not_exists():
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{S3_ENDPOINT}",
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY
    )
    try:
        s3.head_bucket(Bucket=S3_BUCKET)
        print(f"Bucket '{S3_BUCKET}' đã tồn tại.")
    except:
        s3.create_bucket(Bucket=S3_BUCKET)
        print(f"Đã tạo bucket '{S3_BUCKET}'.")

def init_duckdb_s3():
    conn = duckdb.connect()
    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute(f"""
        SET s3_endpoint='{S3_ENDPOINT}';
        SET s3_access_key_id='{S3_ACCESS_KEY}';
        SET s3_secret_access_key='{S3_SECRET_KEY}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return conn

def load_dim_table_to_s3(conn, df: pd.DataFrame, table_name: str):
    path = f"s3://{S3_BUCKET}/{S3_PREFIX}/{table_name}.parquet"
    conn.register("temp_df", df)
    conn.execute(f"COPY temp_df TO '{path}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)")
    print(f"  ✔ {table_name} → {path} ({len(df)} dòng)")

def load_fact_sales_to_s3(conn, df: pd.DataFrame):
    path = f"s3://{S3_BUCKET}/{S3_PREFIX}/fact_sales.parquet"
    conn.register("temp_fact", df)
    conn.execute(f"COPY temp_fact TO '{path}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)")
    print(f"  ✔ fact_sales → {path} ({len(df)} dòng)")

def create_cdc_state_on_s3(conn):
    df = pd.DataFrame({"last_order_date": pd.to_datetime(["1970-01-01"])})
    path = f"s3://{S3_BUCKET}/{S3_PREFIX}/cdc_state.parquet"
    conn.register("cdc_df", df)
    conn.execute(f"COPY cdc_df TO '{path}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)")
    print("  ✔ cdc_state khởi tạo.")

def load_full_to_lakehouse(dataframes: dict):
    create_minio_bucket_if_not_exists()
    conn = init_duckdb_s3()
    load_dim_table_to_s3(conn, dataframes["dim_date"], "dim_date")
    load_dim_table_to_s3(conn, dataframes["dim_customers"], "dim_customers")
    load_dim_table_to_s3(conn, dataframes["dim_products"], "dim_products")
    load_dim_table_to_s3(conn, dataframes["dim_employees"], "dim_employees")
    load_fact_sales_to_s3(conn, dataframes["fact_sales"])
    create_cdc_state_on_s3(conn)
    conn.close()
    print("✅ Đã load toàn bộ Star Schema lên MinIO Lakehouse.")