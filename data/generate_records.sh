#!/usr/bin/env python3
import csv
import random
import datetime
import os
import sys

TOTAL_RECORDS = 2000000
WHALE_PERCENTAGE = 0.10
WHALE_RECORDS = int(TOTAL_RECORDS * WHALE_PERCENTAGE)

OUTPUT_PATH = "/data/cdr_data.csv"
WHALE_CALLER_ID = "WHALE-0001"

TOWER_IDS = [f"TOWER_{i:03d}" for i in range(1, 101)]
CALL_TYPES = ["VOICE", "SMS", "DATA"]

def generate_timestamp(start_date, end_date):
    time_between_dates = end_date - start_date
    days_between_dates = time_between_dates.days
    random_number_of_days = random.randrange(days_between_dates)
    random_seconds = random.randrange(86400)
    return start_date + datetime.timedelta(days=random_number_of_days, seconds=random_seconds)

def main():
    if os.path.exists(OUTPUT_PATH):
        print(f"File {OUTPUT_PATH} already exists. Skipping generation.")
        sys.exit(0)

    start_date = datetime.datetime(2023, 1, 1)
    end_date = datetime.datetime(2023, 12, 31)

    print(f"Generating {TOTAL_RECORDS} CDRs...")
    
    with open(OUTPUT_PATH, mode='w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(["caller_id", "receiver_id", "duration_sec", "tower_id", "timestamp", "call_type", "charge_amount"])
        
        count = 0
        
        buffer = []
        buffer_size = 100000
        
        whale_per_buffer = int(buffer_size * WHALE_PERCENTAGE)
        normal_per_buffer = buffer_size - whale_per_buffer
        
        records_generated = 0
        
        while records_generated < TOTAL_RECORDS:
            current_batch = []
            
            for _ in range(whale_per_buffer):
                receiver_id = f"USER-{random.randint(1000, 9999)}"
                duration = random.randint(1, 3600)
                tower = random.choice(TOWER_IDS)
                ts = generate_timestamp(start_date, end_date).isoformat()
                c_type = random.choice(CALL_TYPES)
                charge = round(random.uniform(0.1, 5.0), 2)
                current_batch.append([WHALE_CALLER_ID, receiver_id, duration, tower, ts, c_type, charge])
                
            for _ in range(normal_per_buffer):
                caller_id = f"USER-{random.randint(10000, 99999)}"
                receiver_id = f"USER-{random.randint(1000, 9999)}"
                duration = random.randint(1, 3600)
                tower = random.choice(TOWER_IDS)
                ts = generate_timestamp(start_date, end_date).isoformat()
                c_type = random.choice(CALL_TYPES)
                charge = round(random.uniform(0.1, 5.0), 2)
                current_batch.append([caller_id, receiver_id, duration, tower, ts, c_type, charge])
                
            random.shuffle(current_batch)
            
            for row in current_batch:
                writer.writerow(row)
                records_generated += 1
                if records_generated >= TOTAL_RECORDS:
                    break
            
            print(f"Generated {records_generated} / {TOTAL_RECORDS} records")
            
    print("Record generation complete.")

if __name__ == "__main__":
    main()
