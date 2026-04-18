import sys
import json
from datetime import datetime, timezone
import os
import math
from pyspark.sql import SparkSession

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

def custom_partitioner(key):
    return sum(ord(c) for c in str(key)) % 200

def find_anomalies(record):
    caller_id, records_iterable = record
    records = list(records_iterable)
    n = len(records)
    if n <= 1:
        return []

    mean_dur = sum(r[1] for r in records) / n
    variance = sum((r[1] - mean_dur) ** 2 for r in records) / n
    stddev = math.sqrt(variance)

    anomalies = []
    for ts, dur in records:
        if abs(dur - mean_dur) > 3 * stddev:
            anomalies.append((caller_id, ts, dur, float(mean_dur), float(stddev)))
    return anomalies

def main():
    if len(sys.argv) < 3:
        print("Usage: anomalous_calls.py <input_path> <run_id>")
        sys.exit(1)
        
    input_path = sys.argv[1]
    run_id = sys.argv[2]
    job_name = "anomalous_call_detection"
    output_path = f"file:///output/{job_name}/{run_id}"
    
    spark = SparkSession.builder \
        .appName(job_name) \
        .getOrCreate()
        
    try:
        df = spark.read.csv(input_path, header=True, inferSchema=True)
        in_count = df.count()
        
        kv_rdd = df.select("caller_id", "timestamp", "duration_sec").rdd \
            .map(lambda row: (row.caller_id, (row.timestamp, row.duration_sec)))
        
        partitioned_rdd = kv_rdd.partitionBy(200, custom_partitioner)
        
        anomalies_rdd = partitioned_rdd.groupByKey().flatMap(find_anomalies)
        
        schema = ["caller_id", "call_timestamp", "duration_sec", "user_mean_duration", "user_stddev"]
        result_df = anomalies_rdd.toDF(schema)
        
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
