# Data Ingestion from S3 → RDS with AWS Glue Fallback (Dockerized Python App)

## Project Overview

This project demonstrates a production-style data ingestion pipeline using AWS services and Docker. The pipeline:

1.Reads a CSV file from Amazon S3

2.Loads the data into Amazon RDS  (MariaDB/MySQL)

3.Automatically falls back to    AWS  Glue Data Catalog if the RDS upload fails

4.Runs inside a Docker container for portability and consistency

This project is ideal for learning cloud data engineering basics, Dockerized Python apps, and AWS service integration.

# Architecture

S3 (CSV file) -->
Dockerized Python App (EC2)
-->
RDS (Primary Target)
 (on failure) -->
AWS Glue Data Catalog (Fallback)

architecture diagram:
![alt text](<screenshots/architecture_diagram .png>)


# Technologies Used

* Python 3.10

* Docker

* AWS S3

* AWS RDS (MariaDB / MySQL)

* AWS Glue Data Catalog

* boto3

* pandas

* SQLAlchemy

* PyMySQL

# Step 1: Create IAM User
## 1. Open AWS Console → IAM → Users → Create user

* Username: data-ingestion-user

* Access type: Programmatic access (CLI)

## 2. Attach Policies

Attach the following AWS managed policies:

* AmazonS3ReadOnlyAccess

* AmazonRDSFullAccess

* AWSGlueConsoleFullAccess

### 3. Save Credentials

* After user creation, copy and save:

* AWS_ACCESS_KEY_ID

* AWS_SECRET_ACCESS_KEY

These will be passed to Docker as environment variables.

## Step 2: Prepare S3
1. Create an S3 Bucket
2. Upload CSV File
3. s3 structure:  

```
my-data-bucket-121/
├── customers.csv
└── glue/ (optional, for Glue fallback)
```
# Step 3: Create RDS Database
 1. Create RDS Instance

* Engine: MariaDB or MySQL

* DB identifier: s3-rds

* Master username: admin

* Password: auto generated (remember it)

2. Security Group Configuration

* Allow EC2 → RDS traffic:

3. Create Database Manually

Connect from EC2:

```
mysql -h <RDS_ENDPOINT> -u admin -p
```
Inside MySQL:
```
CREATE DATABASE data_db;
```

# Step 4: Create AWS Glue Database
*  Console Method

1. Go to AWS Glue → Data Catalog → Databases

2. Click Add database

3. Name: data_fallback_db

4. Create


# Step 5: Python Application Code
app.py

Main responsibilities:

1. Read CSV from S3 using boto3

2. Load data into pandas DataFrame

3. Try inserting into RDS using SQLAlchemy

4. If RDS fails → create Glue table

```
import boto3
import pandas as pd
from sqlalchemy import create_engine
import pymysql
import os

AWS_REGION = "us-east-1"

S3_BUCKET = os.getenv("S3_BUCKET")
S3_KEY = os.getenv("S3_KEY")

RDS_HOST = os.getenv("RDS_HOST")
RDS_USER = os.getenv("RDS_USER")
RDS_PASS = os.getenv("RDS_PASS")
RDS_DB = os.getenv("RDS_DB")
RDS_TABLE = os.getenv("RDS_TABLE")

GLUE_DB = os.getenv("GLUE_DB")
GLUE_TABLE = os.getenv("GLUE_TABLE")
GLUE_S3_LOCATION = os.getenv("GLUE_S3_LOCATION")
 
s3_client = boto3.client("s3", region_name=AWS_REGION)
glue_client = boto3.client("glue", region_name=AWS_REGION)


def read_from_s3():
    print("Reading file from S3...")
    obj = s3_client.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
    df = pd.read_csv(obj["Body"])
    print("Data Loaded Successfully")
    return df


def push_to_rds(df):
    try:
        print("Connecting to RDS...")
        conn_str = f"mysql+pymysql://{RDS_USER}:{RDS_PASS}@{RDS_HOST}/{RDS_DB}"
        engine = create_engine(conn_str)

        df.to_sql(RDS_TABLE, engine, if_exists="replace", index=False)

        print("Data inserted successfully into RDS")
        return True

    except Exception as e:
        print("RDS Upload Failed:", e)
        return False


def fallback_to_glue():
    print("FALLBACK → Registering in AWS Glue")

    try:
        glue_client.create_table(
            DatabaseName=GLUE_DB,
            TableInput={
                "Name": GLUE_TABLE,
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "name", "Type": "string"},
                        {"Name": "email", "Type": "string"},
                    ],
                    "Location": f"s3://{S3_BUCKET}/",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary":
                            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                        "Parameters": {"field.delim": ","},
                    },
                },
                "TableType": "EXTERNAL_TABLE",
            },
        )

        print("Table registered in Glue successfully")

    except Exception as e:
        print("Glue Fallback Failed:", e)


def main():
    df = read_from_s3()

    success = push_to_rds(df)

    if not success:
        fallback_to_glue()


if __name__ == "__main__":
    main()

```
requirements.txt:
```
boto3
pandas
sqlalchemy
pymysql
```
# Step 6: Docker Setup
Dockerfile
```
FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app.py .

CMD ["python", "app.py"]
```

# Step 7: Build Docker Image

```
docker build -t s3-rds-glue-app .
```
s3-rds-glue-app is the image name.

# Step 8: Run Docker Container

```
docker run \
-e AWS_ACCESS_KEY_ID=url\
-e AWS_SECRET_ACCESS_KEY= url\
-e AWS_REGION=us-east-1 \
-e S3_BUCKET=my-data-bucket-121 \
-e S3_KEY=customers.csv \
-e RDS_HOST=s3-rds.cuhkkacg2fgf.us-east-1.rds.amazonaws.com \
-e RDS_USER=admin \
-e RDS_PASS=pass \
-e RDS_DB=data_db \
-e RDS_TABLE=customers \
-e GLUE_DB=data_fallback_db \
-e GLUE_TABLE=customers_fallback \
-e GLUE_S3_LOCATION=s3://my-data-bucket-121/s3-rds-glue \
s3-rds-glue-app
```

![alt text](<screenshots/Screenshot 2026-01-27 100332.png>)

 # Fallback Logic (Important)

If RDS connection fails

OR authentication is denied

➡️ The pipeline automatically registers the dataset as a Glue table

This ensures data discoverability even during DB outages.

![alt text](<screenshots/Screenshot 2026-01-27 101317.png>)


# Expected Output (Success)
```
Expected Output (Success)
Reading file from S3...
Data Loaded Successfully
Connecting to RDS...
Data inserted successfully into RDS
```
# Fallback Case: 
```
RDS Upload Failed...
FALLBACK → Registering in AWS Glue
Table registered in Glue successfully
```
# RDS MySQL Records Screenshot 
![alt text](<screenshots/Screenshot 2026-01-27 100835.png>)
# Key Learnings

* Dockerized Python pipelines

* AWS IAM and credential handling.add

* S3 → RDS ingestion

* Glue Data Catalog as fallback

* Production-style error handling

# Challenges Faced
* IAM permission issues
* RDS connectivity
* Docker networking
* Glue API structure
