# Upload data from local to 'raw' bucket (MinIO) 

import os
from glob import glob
from utils.helper import load_cfg
from utils.minio_client import MinIOClient
from dotenv import load_dotenv

CFG_FILE = "./config/data_lake.yaml"
load_dotenv()   

def extract_load(endpoint_url, access_key, secret_key):
    cfg = load_cfg(CFG_FILE)
    data_lake_cfg = cfg["data_lake"]
    yelp_data_cfg = cfg["yelp_data"]

    client = MinIOClient(
        endpoint_url=endpoint_url,
        access_key=access_key,
        secret_key=secret_key
    )

    client.create_bucket(data_lake_cfg["bucket_name_1"])

    # Upload files
    files = glob(os.path.join(yelp_data_cfg["folder_path"], "*.json"))

    client_minio = client.create_conn()
    for file in files:
        print(f"Uploading {os.path.basename(file)}")

        client_minio.fput_object(
            bucket_name=data_lake_cfg["bucket_name_1"],
            object_name=os.path.join(data_lake_cfg["folder_name"], os.path.basename(file)),
            file_path=file,
        )



if __name__ == "__main__":
    endpoint = os.getenv("MINIO_ENDPOINT")
    access_key = os.getenv("MINIO_ACCESS_KEY")
    secret_key = os.getenv("MINIO_SECRET_KEY")

    extract_load(endpoint, access_key, secret_key)