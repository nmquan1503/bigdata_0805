# config.py
MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_USER = "root"
MYSQL_PASSWORD = "root_password"
MYSQL_DB = "classicmodels"
MYSQL_CONN_STR = f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"

# MinIO / S3
S3_ENDPOINT = "localhost:9000"            # bỏ http://
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadminpassword"
S3_BUCKET = "lakehouse"
S3_PREFIX = "star_schema"

SYNC_INTERVAL_SECONDS = 60