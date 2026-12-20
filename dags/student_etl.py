
# ============================================================
# STUDENT API TO BIGQUERY DATA PIPELINE
# ============================================================
#
# Purpose:
# 1. Extract user records from DummyJSON API.
# 2. Transform the API response into structured records.
# 3. Load the transformed records into Google BigQuery.
# 4. Execute the complete ETL pipeline through one function.
#
# Architecture:
# DummyJSON API -> Python -> BigQuery
#
# This is a practice project using synthetic user data.
# ============================================================


# ============================================================
# IMPORT REQUIRED LIBRARIES
# ============================================================

import logging
import requests

from datetime import datetime, timezone
from google.cloud import bigquery


# ============================================================
# CONFIGURATION
# ============================================================

# API endpoint from which we will retrieve user records.
API_URL = "https://dummyjson.com/users"

# BigQuery dataset where the data will be stored.
DATASET_ID = "alephya_raw"

# BigQuery table where the user records will be loaded.
TABLE_ID = "students"

client = bigquery.Client(
    project="silken-zenith-378617"
)
# Number of records retrieved in each API request.
# Using pagination prevents us from retrieving everything
# in a single request.
BATCH_SIZE = 30


# ============================================================
# FUNCTION 1: EXTRACT DATA FROM API
# ============================================================

def extract_users():

    # Empty list to collect records from all API requests.
    all_users = []

    # API pagination starts from record position zero.
    skip = 0

    # Continue requesting data until all records are retrieved.
    while True:

        # Send a GET request to the API.
        # 'limit' controls the number of records returned.
        # 'skip' controls how many records to skip.
        response = requests.get(
            API_URL,
            params={
                "limit": BATCH_SIZE,
                "skip": skip
            },
            timeout=30
        )

        # Raise an error if the API returns an unsuccessful
        # HTTP response, such as 404 or 500.
        response.raise_for_status()

        # Convert the JSON API response into a Python dictionary.
        result = response.json()

        # Extract the list of users from the API response.
        users = result.get("users", [])

        # Stop pagination if the API returns no records.
        if not users:
            break

        # Add the newly retrieved records to our master list.
        all_users.extend(users)

        # Move to the next batch of records.
        skip += BATCH_SIZE

        # Stop once we have retrieved the total number
        # of records available in the API.
        if skip >= result["total"]:
            break

    # Log the total number of records retrieved.
    logging.info(
        "Extracted %s users from API",
        len(all_users)
    )

    # Return all extracted records to the next function.
    return all_users


# ============================================================
# FUNCTION 2: TRANSFORM API DATA
# ============================================================

def transform_users(users):

    # Capture the current UTC timestamp.
    # This tells us when the records were extracted.
    extracted_at = datetime.now(
        timezone.utc
    ).isoformat()

    # Create an empty list to store transformed records.
    records = []

    # Process each user returned by the API.
    for user in users:

        # Select the fields required for our analytics dataset.
        # Rename API fields to follow our own data naming
        # conventions.
        records.append({

            # Unique user identifier from the source API.
            "student_id": user["id"],

            # Extract first and last names separately.
            "first_name": user["firstName"],
            "last_name": user["lastName"],

            # Contact information.
            "email": user["email"],
            "phone": user.get("phone"),

            # Additional demographic information.
            "age": user["age"],
            "gender": user["gender"],

            # University information, if available.
            # .get() avoids an error if the field is missing.
            "university": user.get("university"),

            # Timestamp indicating when this record
            # was extracted from the API.
            "extracted_at": extracted_at

        })

    # Return the cleaned and structured records.
    return records


# ============================================================
# FUNCTION 3: LOAD DATA INTO BIGQUERY
# ============================================================

def load_to_bigquery(records):

    # Create a BigQuery client.
    # Authentication is handled through Google Application
    # Default Credentials (ADC).
    #
    # Locally: Authenticate using gcloud application-default login.
    # Airflow: Use the Cloud Composer service account.
    client = bigquery.Client(
        project="silken-zenith-378617"
    )

    # Construct the fully qualified BigQuery table name.
    # Format: project.dataset.table
    table_ref = (
        f"{client.project}.{DATASET_ID}.{TABLE_ID}"
    )

    # Define the BigQuery table schema.
    # This specifies the column names and their data types.
    schema = [

        bigquery.SchemaField("student_id", "INT64"),

        bigquery.SchemaField("first_name", "STRING"),

        bigquery.SchemaField("last_name", "STRING"),

        bigquery.SchemaField("email", "STRING"),

        bigquery.SchemaField("phone", "STRING"),

        bigquery.SchemaField("age", "INT64"),

        bigquery.SchemaField("gender", "STRING"),

        bigquery.SchemaField("university", "STRING"),

        bigquery.SchemaField("extracted_at", "TIMESTAMP")

    ]

    # Configure the BigQuery load job.
    job_config = bigquery.LoadJobConfig(

        # Apply the schema defined above.
        schema=schema,

        # WRITE_TRUNCATE replaces the existing table data.
        # This is suitable for our initial practice exercise.
        # For production, we will implement incremental loading.
        write_disposition="WRITE_TRUNCATE"

    )

    # Submit the records to BigQuery as a load job.
    job = client.load_table_from_json(

        records,

        table_ref,

        job_config=job_config

    )

    # Wait until BigQuery finishes processing the load job.
    # This also raises an exception if the job fails.
    job.result()

    # Log the successful completion of the load operation.
    logging.info(
        "Successfully loaded %s records into %s",
        len(records),
        table_ref
    )


# ============================================================
# FUNCTION 4: EXECUTE COMPLETE ETL PIPELINE
# ============================================================

def run_pipeline():

    # Log the beginning of the pipeline execution.
    logging.info("Starting student data pipeline")

    # STEP 1: Extract records from the source API.
    users = extract_users()

    # Stop execution if the API returns no records.
    # This prevents accidentally replacing the destination
    # table with an empty dataset.
    if not users:
        raise ValueError("No users received from API")

    # STEP 2: Transform the extracted records.
    records = transform_users(users)

    # STEP 3: Load transformed records into BigQuery.
    load_to_bigquery(records)

    # Log successful completion of the entire pipeline.
    logging.info("Student data pipeline completed successfully")

# ============================================================
# EXECUTE PIPELINE
# ============================================================

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_pipeline()
# ============================================================
# END OF PIPELINE
# ============================================================
