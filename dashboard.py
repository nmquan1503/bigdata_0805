# dashboard.py
import streamlit as st
import duckdb
from config import S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET, S3_PREFIX

st.set_page_config(page_title="Star Schema Lakehouse Dashboard", layout="wide")
st.title("📊 ClassicModels Lakehouse (MinIO + DuckDB)")

def get_fresh_connection():
    """Tạo kết nối DuckDB mới mỗi lần, không cache."""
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

# Kiểm tra kết nối Lakehouse
try:
    conn = get_fresh_connection()
    test = conn.execute(f"SELECT COUNT(*) FROM 's3://{S3_BUCKET}/{S3_PREFIX}/fact_sales.parquet'").fetchone()
    st.success(f"Kết nối Lakehouse thành công! Số dòng fact_sales: {test[0]}")
    conn.close()
except Exception as e:
    st.error(f"Không đọc được dữ liệu: {e}")
    st.stop()

st.sidebar.header("Phân tích Star Schema")
option = st.sidebar.selectbox("Chọn:", [
    "Doanh thu theo dòng sản phẩm",
    "Top 10 khách hàng",
    "Doanh thu theo tháng",
    "Số đơn hàng theo nhân viên",
    "Dữ liệu fact_sales thô",
    "Dữ liệu dim_customers"
])

base = f"s3://{S3_BUCKET}/{S3_PREFIX}"
fact = f"{base}/fact_sales.parquet"
dim_product = f"{base}/dim_products.parquet"
dim_customer = f"{base}/dim_customers.parquet"
dim_date = f"{base}/dim_date.parquet"
dim_emp = f"{base}/dim_employees.parquet"

query = ""
if option == "Doanh thu theo dòng sản phẩm":
    query = f"""
        SELECT p.productLine, COUNT(*) num_orders, SUM(f.total_amount) revenue
        FROM '{fact}' f
        JOIN '{dim_product}' p ON f.product_key = p.product_key
        GROUP BY p.productLine ORDER BY revenue DESC
    """
elif option == "Top 10 khách hàng":
    query = f"""
        SELECT c.customer_name, COUNT(*) orders, SUM(f.total_amount) spent
        FROM '{fact}' f
        JOIN '{dim_customer}' c ON f.customer_key = c.customer_key
        GROUP BY c.customer_name ORDER BY spent DESC LIMIT 10
    """
elif option == "Doanh thu theo tháng":
    query = f"""
        SELECT d.year, d.month, SUM(f.total_amount) revenue
        FROM '{fact}' f
        JOIN '{dim_date}' d ON f.date_key = d.date_key
        GROUP BY d.year, d.month ORDER BY d.year, d.month
    """
elif option == "Số đơn hàng theo nhân viên":
    query = f"""
        SELECT e.firstName || ' ' || e.lastName AS employee, COUNT(*) orders
        FROM '{fact}' f
        JOIN '{dim_emp}' e ON f.employee_key = e.employee_key
        GROUP BY employee ORDER BY orders DESC
    """
elif option == "Dữ liệu fact_sales thô":
    query = f"SELECT * FROM '{fact}' LIMIT 100"
else:
    query = f"SELECT * FROM '{dim_customer}' LIMIT 100"

# Thực hiện query với connection tươi
conn2 = get_fresh_connection()
try:
    df = conn2.execute(query).fetchdf()
    st.dataframe(df)

    if 'revenue' in df.columns:
        st.bar_chart(df.set_index(df.columns[0])['revenue'])
    elif 'spent' in df.columns:
        st.bar_chart(df.set_index(df.columns[0])['spent'])
    elif 'orders' in df.columns and 'employee' in df.columns:
        st.bar_chart(df.set_index('employee')['orders'])
    elif 'orders' in df.columns and 'year' not in df.columns:
        st.bar_chart(df.set_index(df.columns[0])['orders'])
except Exception as e:
    st.error(f"Lỗi truy vấn: {e}")
finally:
    conn2.close()