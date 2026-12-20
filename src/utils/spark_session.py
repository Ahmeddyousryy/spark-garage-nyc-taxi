from pyspark.sql import SparkSession
from config.settings import (
    GARAGE_ENDPOINT,
    GARAGE_ACCESS_KEY,
    GARAGE_SECRET_KEY,
    GARAGE_REGION
)

def create_spark_session():
    # Create Spark session
    spark = (
        SparkSession.builder
        .appName("NewYork-Taxi-Pipeline")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.5.0"
        )
        .getOrCreate()
    )

    # Configure Hadoop S3A
    s3a_config = {
        # Garage endpoint
        "fs.s3a.endpoint": GARAGE_ENDPOINT,
        "fs.s3a.endpoint.region": "garage",

        # Credentials
        "fs.s3a.access.key": GARAGE_ACCESS_KEY,
        "fs.s3a.secret.key": GARAGE_SECRET_KEY  ,

        # Connection settings
        "fs.s3a.path.style.access": "true",
        "fs.s3a.connection.ssl.enabled": "false",

        # S3A implementation
        "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",

        # Authentication
        "fs.s3a.aws.credentials.provider":
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",

        # Connection behavior
        "fs.s3a.connection.maximum": "100",
        "fs.s3a.attempts.maximum": "3",
        "fs.s3a.retry.limit": "3"
    }

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    for key, value in s3a_config.items():
        hadoop_conf.set(key, value)

    return spark