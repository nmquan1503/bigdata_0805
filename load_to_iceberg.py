# load_to_iceberg.py
import pandas as pd
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    IntegerType, StringType, DecimalType, DateType, NestedField, LongType, TimestampType
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform
import pyarrow as pa
from typing import Dict
from config import ICEBERG_CATALOG_URI, ICEBERG_WAREHOUSE

def get_iceberg_catalog():
    """Khởi tạo Iceberg REST Catalog"""
    return load_catalog(
        "default",
        **{
            "uri": ICEBERG_CATALOG_URI,
            "warehouse": ICEBERG_WAREHOUSE,
            "type": "rest",
            "s3.endpoint": "http://localhost:9000",
            "s3.access-key-id": "minioadmin",
            "s3.secret-access-key": "minioadminpassword",
            "s3.region": "us-east-1",
        }
    )

def create_iceberg_dim_date(catalog):
    """Tạo bảng dim_date trong Iceberg"""
    try:
        catalog.drop_table("classicmodels.dim_date")
    except:
        pass
    
    schema = Schema(
        NestedField(1, "date_key", IntegerType(), required=True),
        NestedField(2, "full_date", DateType()),
        NestedField(3, "year", IntegerType()),
        NestedField(4, "quarter", IntegerType()),
        NestedField(5, "month", IntegerType()),
        NestedField(6, "day", IntegerType()),
        NestedField(7, "day_of_week", IntegerType()),
        NestedField(8, "is_weekend", IntegerType()),
    )
    
    table = catalog.create_table(
        "classicmodels.dim_date",
        schema=schema,
        partition_spec=PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="year")
        )
    )
    return table

def create_iceberg_dim_customers(catalog):
    """Tạo bảng dim_customers trong Iceberg"""
    try:
        catalog.drop_table("classicmodels.dim_customers")
    except:
        pass
    
    schema = Schema(
        NestedField(1, "customer_key", IntegerType(), required=True),
        NestedField(2, "customerNumber", IntegerType()),
        NestedField(3, "customer_name", StringType()),
        NestedField(4, "city", StringType()),
        NestedField(5, "state", StringType()),
        NestedField(6, "country", StringType()),
        NestedField(7, "creditLimit", DecimalType(10, 2)),
    )
    
    return catalog.create_table("classicmodels.dim_customers", schema=schema)

def create_iceberg_fact_sales(catalog):
    """Tạo bảng fact_sales trong Iceberg"""
    try:
        catalog.drop_table("classicmodels.fact_sales")
    except:
        pass
    
    schema = Schema(
        NestedField(1, "sale_id", StringType(), required=True),
        NestedField(2, "date_key", IntegerType()),
        NestedField(3, "customer_key", IntegerType()),
        NestedField(4, "product_key", IntegerType()),
        NestedField(5, "employee_key", IntegerType()),
        NestedField(6, "quantityOrdered", IntegerType()),
        NestedField(7, "priceEach", DecimalType(10, 2)),
        NestedField(8, "total_amount", DecimalType(12, 2)),
    )
    
    return catalog.create_table(
        "classicmodels.fact_sales",
        schema=schema,
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="date_key")
        )
    )

def write_to_iceberg_table(table, df: pd.DataFrame, table_name: str):
    """Ghi DataFrame vào bảng Iceberg"""
    # Chuyển DataFrame thành PyArrow Table
    arrow_table = pa.Table.from_pandas(df)
    table.append(arrow_table)
    print(f"✅ Đã ghi {len(df)} dòng vào bảng {table_name}")

def load_all_to_iceberg(dataframes: Dict[str, pd.DataFrame]):
    """Load toàn bộ dữ liệu vào Iceberg"""
    catalog = get_iceberg_catalog()
    
    # Tạo namespace nếu chưa tồn tại
    try:
        catalog.create_namespace("classicmodels")
    except:
        pass
    
    # Tạo và load các bảng
    dim_date_table = create_iceberg_dim_date(catalog)
    write_to_iceberg_table(dim_date_table, dataframes["dim_date"], "classicmodels.dim_date")
    
    dim_cust_table = create_iceberg_dim_customers(catalog)
    write_to_iceberg_table(dim_cust_table, dataframes["dim_customers"], "classicmodels.dim_customers")
    
    # ... (tương tự cho các bảng khác)
    
    fact_table = create_iceberg_fact_sales(catalog)
    write_to_iceberg_table(fact_table, dataframes["fact_sales"], "classicmodels.fact_sales")
    
    print("✅ Đã load toàn bộ dữ liệu vào Iceberg tables")