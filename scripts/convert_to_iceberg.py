import os
import logging
from pyspark.sql import SparkSession
from dotenv import load_dotenv

from utils.helper import load_cfg
from utils.minio_client import MinIOClient
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

CFG_FILE = "./config/data_lake.yaml"


def create_spark_iceberg_session(endpoint_url, access_key, secret_key, warehouse_path, catalog_name):
    iceberg_package = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"

    aws_package = "org.apache.hadoop:hadoop-aws:3.3.4"

    spark = (
        SparkSession.builder
        .appName("Yelp → Iceberg Lakehouse")
        .config("spark.jars.packages", f"{iceberg_package},{aws_package}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog_name}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse_path)

        # S3 / MinIO
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{endpoint_url}")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

        # Iceberg S3 IO
        .config("spark.sql.catalog.hadoop.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

        # Parquet timestamp handling
        .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .getOrCreate()
    )

    return spark


def convert_to_iceberg(endpoint, access_key, secret_key):
    cfg = load_cfg(CFG_FILE)
    data_lake_cfg = cfg["data_lake"]

    # ========================
    # Iceberg config
    # ========================
    CATALOG_NAME = "yelp_lake"
    NAMESPACE = "processed_data"
    WAREHOUSE_PATH = f"s3a://{data_lake_cfg['bucket_name_3']}/iceberg_warehouse"

    # ========================
    # Spark session
    # ========================
    spark = create_spark_iceberg_session(
        endpoint,
        access_key,
        secret_key,
        WAREHOUSE_PATH,
        CATALOG_NAME
    )
    logging.info("Spark Iceberg session created")

    # ========================
    # Ensure bucket exists
    # ========================
    client = MinIOClient(endpoint, access_key, secret_key)
    client.create_bucket(data_lake_cfg["bucket_name_3"])

    # ========================
    # Create namespace (database)
    # ========================
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.{NAMESPACE}")
    logging.info(f"Namespace ready: {CATALOG_NAME}.{NAMESPACE}")

    # ========================
    # Read Silver Parquet
    # ========================
    source_bucket = data_lake_cfg["bucket_name_2"]
    prefix_folder = data_lake_cfg["folder_name"]  # silver_data

    # ========================
    # Read Silver Parquet (TABLE LEVEL)
    # ========================

    table_folders = client.list_table_folders(
        bucket_name=source_bucket,
        prefix=prefix_folder
    )

    logging.info(f"Found {len(table_folders)} silver tables")

    for folder in table_folders:
        table_name = os.path.basename(folder).replace(".parquet", "")
        source_path = f"s3a://{source_bucket}/{folder}"
        full_table_name = f"{CATALOG_NAME}.{NAMESPACE}.{table_name}"

        logging.info(f"Converting {source_path} → {full_table_name}")

        try:
            df = spark.read.parquet(source_path)
            df.createOrReplaceTempView("tmp_table")

            spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")

            spark.sql(f"""
                CREATE TABLE {full_table_name}
                USING iceberg
                AS SELECT * FROM tmp_table
            """)

            logging.info(f"SUCCESS: Iceberg table created: {full_table_name}")

        except Exception as e:
            logging.error(f"FAILED converting {table_name}: {e}")

    spark.stop()


if __name__ == "__main__":
    ENDPOINT_URL_LOCAL = os.getenv('MINIO_ENDPOINT')
    ACCESS_KEY_LOCAL = os.getenv('MINIO_ACCESS_KEY')
    SECRET_KEY_LOCAL = os.getenv('MINIO_SECRET_KEY')

    convert_to_iceberg(
        ENDPOINT_URL_LOCAL,
        ACCESS_KEY_LOCAL,
        SECRET_KEY_LOCAL
    )
