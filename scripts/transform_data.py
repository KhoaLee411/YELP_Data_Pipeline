import os
from glob import glob
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, explode, trim, to_timestamp, to_date
from pyspark.sql.types import DoubleType, IntegerType, TimestampType
from utils.helper import load_cfg

DATA_PATH = "data/"
CFG_FILE = "config/data_lake.yaml"

load_dotenv()

def get_spark_session(endpoint_url, access_key, secret_key):
    """
    Khởi tạo Spark Session với cấu hình MinIO/S3
    """
    spark = SparkSession.builder \
        .appName("YelpETL") \
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{endpoint_url}") \
        .config("spark.hadoop.fs.s3a.access.key", access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4") \
        .getOrCreate()
    return spark

def process_business(df):
    """Xử lý bảng Business"""
    # 1. Cast kiểu dữ liệu
    df = df.withColumn("stars", col("stars").cast(DoubleType())) \
           .withColumn("review_count", col("review_count").cast(IntegerType())) \
           .fillna(0, subset=["review_count"])

    # 2. Flatten & Explode
    # Explode Categories
    df = df.withColumn("categories", split(col("categories"), ", ")) \
           .withColumn("categories", explode(col("categories")))

    # Flatten Attributes 
    if "attributes" in df.columns:
    
        df = df.select("*", "attributes.*").drop("attributes")

    #  3. Clean
    df = df.withColumn("name", trim(col("name"))) \
           .withColumn("address", trim(col("address"))) \
           .fillna(0, subset=["is_open"]) \
           .dropDuplicates(["business_id", "categories"]) 
    return df

def process_user(df):
    """Xử lý bảng User"""
    # 1. Cast kiểu dữ liệu
    df = df.withColumn("review_count", col("review_count").cast(IntegerType())) \
           .withColumn("yelping_since", to_timestamp(col("yelping_since"))) \
           .fillna(0, subset=["review_count"])

    # 2. Remove compliments 
    compliment_cols = [c for c in df.columns if c.startswith("compliment")]
    df = df.drop(*compliment_cols)

    # 3. Clean
    df = df.dropDuplicates(["user_id"])
    
    return df

def process_review(df):
    """Xử lý bảng Review"""
    # 1. Cast kiểu dữ liệu
    df = df.withColumn("stars", col("stars").cast(DoubleType())) \
           .withColumn("date", to_timestamp(col("date")))

    # 2. Clean
    df = df.dropDuplicates(["review_id"])
    
    return df

def process_checkin(df):
    """Xử lý bảng Checkin"""
    # 1. Explode date (flatten)
    # Checkin date là chuỗi: "2010-01-20 12:00:00, 2010-01-21..."
    df = df.withColumn("date", split(col("date"), ", ")) \
           .withColumn("date", explode(col("date"))) \
           .withColumn("date", to_timestamp(col("date"))) 

    # 2. Clean
    # 1 business_id sẽ có nhiều dòng. Nên dedup theo cả business_id và date.
    df = df.dropDuplicates(["business_id", "date"])
    
    return df

def process_tip(df):
    """Xử lý bảng Tip"""
    df = df.dropDuplicates(["user_id", "business_id", "date", "text"])
    return df

def transform_data_spark(endpoint_url, access_key, secret_key):
    # Load config
    cfg = load_cfg(CFG_FILE)
    data_lake_cfg = cfg["data_lake"]
    bucket_name = data_lake_cfg['bucket_name_2']
    folder_name = data_lake_cfg['folder_name']

    # Khởi tạo Spark
    spark = get_spark_session(endpoint_url, access_key, secret_key)

    # Lấy danh sách file local
    all_fps = glob(os.path.join(DATA_PATH, "yelp_academic_dataset_*.json"))

    for file_path in all_fps:
        file_name = os.path.basename(file_path)
        file_type = file_name.replace('yelp_academic_dataset_', '').replace('.json', '')
        
        print(f"Processing {file_type} data from {file_name} with Spark...")

        try:
            # Đọc JSON (Spark tự động infer schema)
            # df = spark.read.json(file_path)
            df = spark.read.json(file_path).limit(2000)

            # Transform theo loại file
            if file_type == 'business':
                df_transformed = process_business(df)
            elif file_type == 'user':
                df_transformed = process_user(df)
            elif file_type == 'review':
                df_transformed = process_review(df)
            elif file_type == 'checkin':
                df_transformed = process_checkin(df)
            elif file_type == 'tip':
                df_transformed = process_tip(df)
            else:
                print(f"Skipping unknown type: {file_type}")
                continue

            # Ghi ra MinIO dưới dạng Parquet
            output_path = f"s3a://{bucket_name}/{folder_name}/{file_type}.parquet"
            
            # Mode "overwrite" sẽ ghi đè nếu file đã tồn tại
            # Coalesce(1) để gom lại thành 1 file parquet nếu dữ liệu nhỏ (tùy chọn)
            # Với dữ liệu lớn, bỏ coalesce(1) để tận dụng ghi đa luồng
            print(f"Writing to {output_path}...")
            df_transformed.write.mode("overwrite").parquet(output_path)
            
            print(f"Finished {file_type}.")
            print("="*50)

        except Exception as e:
            print(f"Error processing {file_name}: {e}")
            import traceback
            traceback.print_exc()

    spark.stop()

if __name__ == "__main__":
    ENDPOINT_URL_LOCAL = os.getenv('MINIO_ENDPOINT')
    ACCESS_KEY_LOCAL = os.getenv('MINIO_ACCESS_KEY')
    SECRET_KEY_LOCAL = os.getenv('MINIO_SECRET_KEY')
    
    transform_data_spark(ENDPOINT_URL_LOCAL, ACCESS_KEY_LOCAL, SECRET_KEY_LOCAL)