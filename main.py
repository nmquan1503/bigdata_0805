# main.py
import time
import schedule
from sqlalchemy import create_engine
from extract import extract_all
from load_lakehouse import load_full_to_lakehouse
from cdc_sync import sync_new_sales
from config import MYSQL_CONN_STR, SYNC_INTERVAL_SECONDS

def run_initial_etl():
    print("🚀 Bắt đầu ETL toàn bộ dữ liệu từ MySQL lên MinIO (DuckLake)...")
    engine = create_engine(MYSQL_CONN_STR)
    data = extract_all(engine)
    engine.dispose()
    load_full_to_lakehouse(data)
    print("✅ ETL khởi tạo hoàn tất.\n")

def run_cdc_loop():
    sync_new_sales()
    schedule.every(SYNC_INTERVAL_SECONDS).seconds.do(sync_new_sales)
    print(f"⏳ CDC đang chạy, kiểm tra mỗi {SYNC_INTERVAL_SECONDS}s. Nhấn Ctrl+C để dừng.")
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    run_initial_etl()
    run_cdc_loop()