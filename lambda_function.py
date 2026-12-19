
import json
import boto3
import urllib.request
from datetime import datetime, timezone

s3 = boto3.client(s3)

BUCKET_NAME = dazn-project-bronze-bucket

# Your customer API endpoint
API_URL = http://127.0.0.1:8002/customers


def lambda_handler(event, context)

    try
        # Get customer data from API
        request = urllib.request.Request(API_URL)

        with urllib.request.urlopen(request, timeout=30) as response
            raw_data = response.read().decode(utf-8)

        # Generate file name
        timestamp = datetime.now(timezone.utc).strftime(%Y%m%d_%H%M%S)

        file_name = frawcustomerscustomers_{timestamp}.json

        # Upload raw JSON data to S3
        s3.put_object(
            Bucket=BUCKET_NAME,
            Key=file_name,
            Body=raw_data,
            ContentType=applicationjson
        )

        print(Customer data successfully uploaded to S3)

        return {
            statusCode 200,
            body json.dumps({
                message Data uploaded successfully,
                file file_name
            })
        }

    except Exception as error
        print(fError {str(error)})
        raise
