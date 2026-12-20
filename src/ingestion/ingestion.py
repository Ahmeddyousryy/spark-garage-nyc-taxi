import boto3
import requests
from config.settings import BUCKET_NAME
import os



def upload_taxi_data_to_s3(taxi_type, year, month, s3_client):

    ## URL for the API request
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{taxi_type}_tripdata_{year}-{month}.parquet"

    ## path to the file where temporary data will be donwloaded first before being uploaded
    local_file = f"/tmp/temp-taxi/{taxi_type}_tripdata_{year}-{month}.parquet"

    ## making the API request to download the data
    response = requests.get(url,stream=True)
    response.raise_for_status()

    ## creating a directory for saving the temporary data
    os.makedirs("/tmp/temp-taxi", exist_ok=True)

    ## reading the data in chunks of 1MB and save each chunk in the specified file
    with open(local_file,'wb') as file:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            if chunk:
                file.write(chunk)

    print(f"Downloading file {taxi_type}_tripdata_{year}-{month}.parquet is completed!")

    ## upload the file into the object storage
    s3_client.upload_file(
        local_file,
        BUCKET_NAME,
        f"bronze/{taxi_type}/{year}-{month}.parquet"

    )
    print(f"Uploading file {taxi_type}_tripdata_{year}-{month}.parquet is completed!")

    ## clean the temporary data
    os.remove(local_file)




def ingest_yellow_taxi_data_to_s3(s3_client):
    ## months needed to be uploaded
    months = ["01","02","03","04","05","06","07","08","09","10","11","12"]

    ## years needed to be uploaded
    years = ["2019","2020","2021","2022","2023"]

    for year in years:
        for month in months:
            upload_taxi_data_to_s3("yellow",year , month, s3_client)

def ingest_zone_taxi_lookup_to_s3(s3_client):

    ## URL for the zone lookup file
    url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

    ## path to the temporary local file
    local_file = "/tmp/temp-taxi/taxi_zone_lookup.csv"


    ## making the request and downloading the entire file
    response = requests.get(url)
    response.raise_for_status()

    ## creating a directory for temporary data
    os.makedirs("/tmp/temp-taxi", exist_ok=True)

    with open(local_file,'wb') as file:
        file.write(response.content)

    print("Downloading taxi_zone_lookup.csv is completed!")

    s3_client.upload_file(
        local_file,
        BUCKET_NAME,
        "bronze/taxi_zone_lookup.csv"
    )



def ingest_ride_services_data_to_s3(s3_client):
    ## months needed to be uploaded
    months = ["01","02","03","04","05","06","07","08","09","10","11","12"]

    ## years needed to be uploaded
    years = ["2023","2024"]

    for year in years:
        for month in months:
            upload_taxi_data_to_s3("fhvhv",year , month, s3_client)