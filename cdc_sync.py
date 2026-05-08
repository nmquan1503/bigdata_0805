# cdc_sync.py
import duckdb
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine
from extract import extract_fact_sales, extract_dim_date
from config import S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET, S3_PREFIX, MYSQL_CONN_STR

def get_duckdb_s3():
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

def get_last_order_date(conn):
    try:
        df = conn.execute(f"SELECT * FROM 's3://{S3_BUCKET}/{S3_PREFIX}/cdc_state.parquet'").fetchdf()
        return df["last_order_date"].max().date()
    except:
        return datetime(1970,1,1).date()

def update_last_order_date(conn, new_date):
    df = pd.DataFrame({"last_order_date": [pd.Timestamp(new_date)]})
    path = f"s3://{S3_BUCKET}/{S3_PREFIX}/cdc_state.parquet"
    conn.register("update_cdc", df)
    conn.execute(f"COPY update_cdc TO '{path}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)")

def sync_new_sales():
    print(f"[{datetime.now()}] 🔄 Bắt đầu CDC...")
    conn_s3 = get_duckdb_s3()
    last_date = get_last_order_date(conn_s3)

    engine = create_engine(MYSQL_CONN_STR)
    try:
        df_fact = extract_fact_sales(engine, last_order_date=last_date)
        if df_fact.empty:
            print("   Không có dữ liệu mới.")
            return

        fact_path = f"s3://{S3_BUCKET}/{S3_PREFIX}/fact_sales.parquet"
        try:
            old_fact = conn_s3.execute(f"SELECT * FROM '{fact_path}'").fetchdf()
            combined = pd.concat([old_fact, df_fact], ignore_index=True)
        except:
            combined = df_fact

        dim_date_path = f"s3://{S3_BUCKET}/{S3_PREFIX}/dim_date.parquet"
        old_dim_date = conn_s3.execute(f"SELECT * FROM '{dim_date_path}'").fetchdf()
        df_new_dates = extract_dim_date(engine)
        existing_keys = old_dim_date["date_key"].tolist()
        new_dates = df_new_dates[~df_new_dates["date_key"].isin(existing_keys)]
        if not new_dates.empty:
            updated_dim_date = pd.concat([old_dim_date, new_dates], ignore_index=True)
            conn_s3.register("temp_dim_date", updated_dim_date)
            conn_s3.execute(f"COPY temp_dim_date TO '{dim_date_path}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)")

        conn_s3.register("temp_fact", combined)
        conn_s3.execute(f"COPY temp_fact TO '{fact_path}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)")

        max_order_date = df_fact["date_key"].max()
        new_max_date = pd.to_datetime(str(max_order_date), format="%Y%m%d").date()
        update_last_order_date(conn_s3, new_max_date)
        print(f"   ✅ Đã thêm {len(df_fact)} dòng. Mốc mới: {new_max_date}")
    finally:
        engine.dispose()
        conn_s3.close()