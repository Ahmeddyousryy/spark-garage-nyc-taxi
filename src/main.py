from utils.spark_session import create_spark_session
from utils.storage import create_bucket
from utils.storage import read_normalize_parquet_files
from config.settings import*
from ingestion.ingestion import ingest_yellow_taxi_data_to_s3
from ingestion.ingestion import ingest_zone_taxi_lookup_to_s3 
from ingestion.ingestion import ingest_ride_services_data_to_s3 
from processing.yellow_workload import yellow_taxi_workload
from processing.service_trip_workload import service_trip_workload_complex
from processing.service_trip_workload import service_trip_workload_simple
from pyspark.sql import functions as F
import time
import boto3



spark = create_spark_session()

s3 = boto3.client(
    "s3",
    endpoint_url=GARAGE_ENDPOINT,
    aws_access_key_id=GARAGE_ACCESS_KEY,
    aws_secret_access_key=GARAGE_SECRET_KEY,
    region_name=GARAGE_REGION
)

################################# DATA INGESTION INTO THE OBJECT STORAGE #############################################
# create bucket in the object storage
create_bucket(BUCKET_NAME=BUCKET_NAME,s3_client=s3)

# ingest the data from the source system into the object storage (Bronze layer)
ingest_yellow_taxi_data_to_s3(s3_client=s3)
ingest_zone_taxi_lookup_to_s3(s3_client=s3)

ingest_ride_services_data_to_s3(s3_client=s3)





########################################## FIRST WORKLOAD (SIMPLE) #######################################


start_time = time.perf_counter()

service_trip_workload_simple()
spark.stop()

end_time = time.perf_counter()
workload_time = end_time - start_time
print(f"Workload time: {workload_time:.2f} seconds")



########################################## SECOND WORKLOAD (COMPLEX) #######################################


start_time = time.perf_counter()

service_trip_workload_complex(s3,spark)
spark.stop()

end_time = time.perf_counter()
workload_time = end_time - start_time
print(f"Workload time: {workload_time:.2f} seconds")

