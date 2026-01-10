import os
import pandas as pd
from glob import glob
from minio import Minio
import s3fs
from dotenv import load_dotenv
from utils.helper import load_cfg
from utils.minio_client import MinIOClient

DATA_PATH = "data/"
CFG_FILE = "config/data_lake.yaml"

load_dotenv()

def enforce_schema(df, file_type):
    """
    Bước 1: Định nghĩa Schema và Ép kiểu (Schema Enforcement)
    """
    if file_type == 'business':
        if 'stars' in df.columns:
            df['stars'] = pd.to_numeric(df['stars'], errors='coerce').astype(float)
        if 'review_count' in df.columns:
            df['review_count'] = pd.to_numeric(df['review_count'], errors='coerce').fillna(0).astype(int)
    
    elif file_type == 'user':
        if 'review_count' in df.columns:
            df['review_count'] = pd.to_numeric(df['review_count'], errors='coerce').fillna(0).astype(int)
        if 'yelping_since' in df.columns:
            df['yelping_since'] = pd.to_datetime(df['yelping_since'], errors='coerce')
    
    elif file_type == 'review':
        if 'stars' in df.columns:
            df['stars'] = pd.to_numeric(df['stars'], errors='coerce').astype(float)
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
        
    elif file_type == 'checkin':
        # date sẽ được xử lý ở bước flatten_and_explode
        pass
        
    return df

def flatten_and_explode(df, file_type):
    """
    Bước 2: Tách và Phẳng hóa dữ liệu (Flattening & Exploding)
    """
    if file_type == 'business':
        # Categories: Chuyển mảng/chuỗi thành các dòng riêng biệt
        if 'categories' in df.columns:
            df['categories'] = df['categories'].str.split(', ')
            df = df.explode('categories')
            
        # Attributes: Phẳng hóa các object lồng nhau
        if 'attributes' in df.columns:
            # Lọc bỏ giá trị None trước khi normalize
            attributes_series = df['attributes'].dropna()
            if not attributes_series.empty:
                attr_df = pd.json_normalize(attributes_series)
                attr_df.index = attributes_series.index
                df = df.drop(columns=['attributes']).join(attr_df)

    elif file_type == 'checkin':
        # Checkins: Tách chuỗi comma-separated timestamps thành từng bản ghi
        if 'date' in df.columns:
            df['date'] = df['date'].str.split(', ')
            df = df.explode('date')
            df['date'] = pd.to_datetime(df['date'], errors='coerce')

    return df

def remove_compliments(df):
    """
    Bước 3: Xóa các cột compliment thay vì unpivot để tránh lỗi bộ nhớ
    Chỉ áp dụng cho bảng user
    """
    compliment_cols = [
        'compliment_hot', 'compliment_more', 'compliment_profile', 
        'compliment_cute', 'compliment_list', 'compliment_note', 
        'compliment_plain', 'compliment_cool', 'compliment_funny', 
        'compliment_writer', 'compliment_photos'
    ]
    
    # Kiểm tra xem các cột này có tồn tại không và xóa chúng
    existing_cols = [col for col in compliment_cols if col in df.columns]
    if existing_cols:
        df = df.drop(columns=existing_cols)
        
    return df

def clean_data(df, file_type):
    """
    Bước 4: Làm sạch và Kiểm tra chất lượng (Data Quality)
    """
    # Loại bỏ trùng lặp
    if file_type == 'business':
        if 'business_id' in df.columns:
            # Lưu ý: Nếu đã explode categories, business_id sẽ bị lặp. 
            # Tuy nhiên yêu cầu deduplication là để đảm bảo không có dữ liệu rác từ Bronze.
            # Có lẽ nên deduplicate TRƯỚC khi explode, hoặc deduplicate dựa trên business_id + category.
            # Ở đây tôi giả định deduplication là cho Bronze data gốc.
            pass
            
        # Xử lý giá trị Null cho is_open
        if 'is_open' in df.columns:
            df['is_open'] = df['is_open'].fillna(0)
        # Chuẩn hóa văn bản
        if 'name' in df.columns:
            df['name'] = df['name'].str.strip()
        if 'address' in df.columns:
            df['address'] = df['address'].str.strip()
            
    elif file_type == 'review':
        if 'review_id' in df.columns:
            df = df.drop_duplicates(subset=['review_id'])
        
    elif file_type == 'user':
        if 'user_id' in df.columns:
            df = df.drop_duplicates(subset=['user_id'])
    
    elif file_type == 'tip':
        # Tip không có ID duy nhất, dùng tổ hợp các trường để deduplicate
        df = df.drop_duplicates(subset=['user_id', 'business_id', 'date', 'text'])

    elif file_type == 'checkin':
        if 'business_id' in df.columns:
            df = df.drop_duplicates(subset=['business_id'])

    return df

def transform_data(endpoint_url, access_key, secret_key):
    # Load minio config
    cfg = load_cfg(CFG_FILE)
    data_lake_cfg = cfg["data_lake"]

    s3_fs = s3fs.S3FileSystem(
        anon=False,
        key=access_key,
        secret=secret_key,
        client_kwargs={'endpoint_url': "".join(["http://", endpoint_url])}
    )

    client = MinIOClient(
        endpoint_url=endpoint_url,
        access_key=access_key,
        secret_key=secret_key
    )

    # Create bucket 'processed'
    client.create_bucket(data_lake_cfg['bucket_name_2'])

    # Transform data
    all_fps = glob(os.path.join(DATA_PATH, "yelp_academic_dataset_*.json"))

    for file in all_fps:
        file_name = os.path.basename(file)
        file_type = file_name.replace('yelp_academic_dataset_', '').replace('.json', '')
        print(f"Processing {file_type} data from {file_name}...")
        
        try:
            # Đọc dữ liệu JSON
            df = pd.read_json(file, lines=True)
            
            # Deduplication
            if file_type == 'business':
                df = df.drop_duplicates(subset=['business_id'])
            elif file_type == 'review':
                df = df.drop_duplicates(subset=['review_id'])
            elif file_type == 'user':
                df = df.drop_duplicates(subset=['user_id'])
            elif file_type == 'tip':
                df = df.drop_duplicates(subset=['user_id', 'business_id', 'date', 'text'])
            elif file_type == 'checkin':
                df = df.drop_duplicates(subset=['business_id'])

            # Thực hiện các bước transform
            df = enforce_schema(df, file_type)
            df = flatten_and_explode(df, file_type)
            
            if file_type == 'user':
                df = remove_compliments(df)
                
            df = clean_data(df, file_type)
            
            # Save to Parquet
            output_file_name = file_name.replace('.json', '.parquet')
            path = f"s3://{data_lake_cfg['bucket_name_2']}/{data_lake_cfg['folder_name']}/{output_file_name}"
            
            df.to_parquet(path, index=False, filesystem=s3_fs, engine='pyarrow')
            print(f"Finished transforming {file_type} data. Saved to: {path}")
            print("="*100)
            
        except Exception as e:
            print(f"Error processing {file_name}: {e}")

if __name__ == "__main__":
    ENDPOINT_URL_LOCAL = os.getenv('MINIO_ENDPOINT')
    ACCESS_KEY_LOCAL = os.getenv('MINIO_ACCESS_KEY')
    SECRET_KEY_LOCAL = os.getenv('MINIO_SECRET_KEY')
    transform_data(ENDPOINT_URL_LOCAL, ACCESS_KEY_LOCAL, SECRET_KEY_LOCAL)
