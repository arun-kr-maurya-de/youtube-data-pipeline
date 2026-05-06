import json
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import io

s3 = boto3.client('s3')

def lambda_handler(event, context):
    
    # 1. Get source bucket + file
    source_bucket = event['Records'][0]['s3']['bucket']['name']
    source_key = event['Records'][0]['s3']['object']['key']
    
    target_bucket = "yt-data-pipeline-ap-south-silver-dev"
    
    try:
        # 2. Read JSON file from S3
        response = s3.get_object(Bucket=source_bucket, Key=source_key)
        content = response['Body'].read()
        
        # 3. Load into Pandas
        df = pd.read_json(io.BytesIO(content))
        
        # 4. Convert to Parquet (in-memory)
        buffer = io.BytesIO()
        table = pa.Table.from_pandas(df)
        pq.write_table(table, buffer)
        
        # 5. Define output path
        parquet_key = source_key.replace(".json", ".parquet")
        
        # 6. Upload to target bucket
        s3.put_object(
            Bucket=target_bucket,
            Key=parquet_key,
            Body=buffer.getvalue()
        )
        
        return {
            "statusCode": 200,
            "body": f"Successfully converted {source_key} to Parquet"
        }
    
    except Exception as e:
        return {
            "statusCode": 500,
            "body": str(e)
        }