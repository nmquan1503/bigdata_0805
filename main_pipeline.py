# main_pipeline.py
import pandas as pd
from extract import get_mysql_connection, extract_all
from load_to_lakehouse_duckdb import (
    setup_duckdb, create_star_schema_tables, load_dataframes_to_duckdb
)
from cdc_sync import IncrementalSync
from config import SYNC_INTERVAL
import time

def run_full_etl():
    """Chạy pipeline ETL đầy đủ"""
    print("=" * 60)
    print("🚀 Bắt đầu pipeline ETL: MySQL -> Lakehouse (Star Schema)")
    print("=" * 60)
    
    # Step 1: Extract từ MySQL
    print("📤 [1/4] Đang trích xuất dữ liệu từ MySQL...")
    conn = get_mysql_connection()
    dataframes = extract_all(conn)
    conn.close()
    
    # In thông tin số lượng bản ghi
    for name, df in dataframes.items():
        print(f"  - {name}: {len(df)} bản ghi")
    
    # Step 2: Transform (đã thực hiện trong extract)
    print("🔧 [2/4] Transform dữ liệu theo Star Schema...")
    
    # Step 3: Load vào Lakehouse
    print("📥 [3/4] Đang load dữ liệu vào DuckDB Lakehouse...")
    duckdb_conn = setup_duckdb()
    create_star_schema_tables(duckdb_conn)
    load_dataframes_to_duckdb(duckdb_conn, dataframes)
    
    # Step 4: Verify kết quả
    print("✅ [4/4] Kiểm tra kết quả:")
    result = duckdb_conn.execute("""
        SELECT 
            d.year,
            d.month,
            p.productLine,
            COUNT(*) as num_orders,
            SUM(f.total_amount) as total_revenue
        FROM fact_sales f
        JOIN dim_date d ON f.date_key = d.date_key
        JOIN dim_products p ON f.product_key = p.product_key
        GROUP BY d.year, d.month, p.productLine
        ORDER BY d.year, d.month, total_revenue DESC
        LIMIT 10
    """).fetchdf()
    
    print(result)
    duckdb_conn.close()
    
    print("\n✅ Pipeline hoàn thành thành công!")
    print(f"File DuckDB: classicmodels_lakehouse.db")
    print(f"Dùng DBeaver hoặc DuckDB CLI để kiểm tra dữ liệu")

def start_cdc_sync():
    """Khởi động CDC sync"""
    print("\n🔄 Khởi động CDC đồng bộ dữ liệu tự động...")
    syncer = IncrementalSync("classicmodels_lakehouse.db")
    syncer.run_scheduled_sync(interval_seconds=SYNC_INTERVAL)

if __name__ == "__main__":
    # Chạy full ETL lần đầu
    run_full_etl()
    
    # Sau đó chạy CDC sync định kỳ
    print(f"\n⏰ CDC sync sẽ chạy mỗi {SYNC_INTERVAL} giây...")
    print("(Nhấn Ctrl+C để dừng)")
    
    try:
        start_cdc_sync()
    except KeyboardInterrupt:
        print("\n👋 Đã dừng pipeline!")