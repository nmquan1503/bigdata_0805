# extract.py
import pandas as pd
from sqlalchemy import create_engine
from typing import Dict
from config import MYSQL_CONN_STR

def get_engine():
    return create_engine(MYSQL_CONN_STR)

def extract_dim_date(engine) -> pd.DataFrame:
    query = """
        SELECT DISTINCT
            orderDate,
            YEAR(orderDate) AS year,
            QUARTER(orderDate) AS quarter,
            MONTH(orderDate) AS month,
            DAY(orderDate) AS day,
            DAYOFWEEK(orderDate) AS day_of_week,
            CASE WHEN DAYOFWEEK(orderDate) IN (1,7) THEN 1 ELSE 0 END AS is_weekend
        FROM orders
        WHERE orderDate IS NOT NULL
    """
    df = pd.read_sql(query, engine)
    df["date_key"] = df["orderDate"].apply(lambda x: int(x.strftime("%Y%m%d")))
    df["full_date"] = df["orderDate"]
    return df[["date_key", "full_date", "year", "quarter", "month", "day", "day_of_week", "is_weekend"]]

def extract_dim_customers(engine) -> pd.DataFrame:
    query = """
        SELECT customerNumber, customerName, contactLastName, contactFirstName,
               city, state, country, creditLimit
        FROM customers
    """
    df = pd.read_sql(query, engine)
    df["customer_key"] = df["customerNumber"]
    df["customer_name"] = df["contactFirstName"] + " " + df["contactLastName"]
    return df[["customer_key", "customerNumber", "customer_name", "city", "state", "country", "creditLimit"]]

def extract_dim_products(engine) -> pd.DataFrame:
    query = "SELECT productCode, productName, productLine, productVendor, MSRP FROM products"
    df = pd.read_sql(query, engine)
    df["product_key"] = df["productCode"].apply(lambda x: hash(x) % 100000)
    return df[["product_key", "productCode", "productName", "productLine", "productVendor", "MSRP"]]

def extract_dim_employees(engine) -> pd.DataFrame:
    query = """
        SELECT e.employeeNumber, e.lastName, e.firstName, e.jobTitle,
               o.city AS office_city, o.country AS office_country
        FROM employees e
        LEFT JOIN offices o ON e.officeCode = o.officeCode
    """
    df = pd.read_sql(query, engine)
    df["employee_key"] = df["employeeNumber"]
    return df[["employee_key", "employeeNumber", "firstName", "lastName", "jobTitle", "office_city", "office_country"]]

def extract_fact_sales(engine, last_order_date=None) -> pd.DataFrame:
    query = """
        SELECT od.orderNumber, o.orderDate, o.customerNumber, od.productCode,
               c.salesRepEmployeeNumber AS employeeNumber,
               od.quantityOrdered, od.priceEach,
               (od.quantityOrdered * od.priceEach) AS total_amount
        FROM orderdetails od
        JOIN orders o ON od.orderNumber = o.orderNumber
        JOIN customers c ON o.customerNumber = c.customerNumber
    """
    if last_order_date:
        query += " WHERE o.orderDate > %(last_date)s"
    df = pd.read_sql(query, engine, params={"last_date": last_order_date} if last_order_date else None)

    # Ép kiểu rõ ràng và thay thế NaN để ghép chuỗi an toàn
    df["orderNumber_str"] = df["orderNumber"].astype(str)
    df["productCode_str"] = df["productCode"].fillna("").astype(str)
    df["sale_id"] = df["orderNumber_str"] + "_" + df["productCode_str"]

    df["date_key"] = df["orderDate"].apply(lambda x: int(x.strftime("%Y%m%d")) if pd.notnull(x) else None)
    df["customer_key"] = df["customerNumber"]
    df["product_key"] = df["productCode"].apply(lambda x: hash(x) % 100000 if pd.notnull(x) else None)
    df["employee_key"] = df["employeeNumber"].fillna(-1).astype(int)
    return df[["sale_id", "date_key", "customer_key", "product_key", "employee_key",
               "quantityOrdered", "priceEach", "total_amount"]]

def extract_all(engine) -> Dict[str, pd.DataFrame]:
    return {
        "dim_date": extract_dim_date(engine),
        "dim_customers": extract_dim_customers(engine),
        "dim_products": extract_dim_products(engine),
        "dim_employees": extract_dim_employees(engine),
        "fact_sales": extract_fact_sales(engine)
    }