import sys
import json
from datetime import datetime, timezone
import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def write_manifest(job_name, run_id, input_path, output_path, in_count, out_count, status):
    manifest = {
        "job_name": job_name,
        "run_id": run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": in_count,
        "output_record_count": out_count,
        "status": status
    }
    
    local_output_path = output_path.replace("file://", "")
    manifest_path = os.path.join(local_output_path, "_MANIFEST.json")
    os.makedirs(local_output_path, exist_ok=True)
    with open(manifest_path, 'w') as f:
        json.dump(manifest, f, indent=2)

def main():
    if len(sys.argv) < 3:
        print("Usage: revenue_recon.py <input_path> <run_id>")
        sys.exit(1)
        
    input_path = sys.argv[1]
    run_id = sys.argv[2]
    job_name = "revenue_reconciliation"
    output_path = f"file:///output/{job_name}/{run_id}"
    
    spark = SparkSession.builder \
        .appName(job_name) \
        .getOrCreate()
        
    try:
        df = spark.read.csv(input_path, header=True, inferSchema=True)
        in_count = df.count()
        
        total_revenue = df.agg(F.sum("charge_amount").alias("total_revenue")).collect()[0]["total_revenue"]
        
        result_df = spark.createDataFrame([(float(total_revenue),)], ["total_revenue"])
        result_df.write.csv(output_path, header=False, mode="overwrite")
        out_count = result_df.count()
        
        status = "SUCCESS"
    except Exception as e:
        print(f"Job failed: {e}")
        status = "FAILURE"
        in_count = 0
        out_count = 0
        raise
    finally:
        write_manifest(job_name, run_id, input_path, output_path, in_count, out_count, status)
        spark.stop()

if __name__ == "__main__":
    main()
