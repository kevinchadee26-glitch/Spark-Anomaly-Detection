import time
import json
import random
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col

# ---------------------------------------------------------
# 1. INITIALIZE SPARK (SPEED LAYER)
# ---------------------------------------------------------
spark = SparkSession.builder \
    .appName("StreamingAnomalyDetection") \
    .master("local[*]") \
    .config("spark.ui.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print(">>> Spark Session Initialized")
print(">>> Starting Stream... (Press Ctrl+C to stop)")

# ---------------------------------------------------------
# 2. DATA SOURCE (Simulated Logs)
# ---------------------------------------------------------
# We use the 'rate' source to generate data automatically.
# rowsPerSecond=10 means 10 log events per second.
logs = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 10) \
    .load()

# ---------------------------------------------------------
# 3. WINDOWING LOGIC (The Core Comparison)
# ---------------------------------------------------------

# A. Sliding Window: 10s window, moves every 5s
# Catches trends that cross boundaries.
sliding = logs.groupBy(
    window(col("timestamp"), "10 seconds", "5 seconds")
).count()

# B. Tumbling Window: 10s window, distinct blocks
# Good for periodic reporting.
tumbling = logs.groupBy(
    window(col("timestamp"), "10 seconds")
).count()

# ---------------------------------------------------------
# 4. MEMORY SINKS
# ---------------------------------------------------------
# We write to in-memory tables so we can query them with SQL below.

sliding_q = sliding.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("sliding") \
    .start()

tumbling_q = tumbling.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("tumbling") \
    .start()

# ---------------------------------------------------------
# 5. MONITORING LOOP (Generates metrics.json)
# ---------------------------------------------------------
# This loop acts as the "Bridge" to the Flask Dashboard.

# Mock messages for the "Recent Logs" table
LOG_MESSAGES = [
    "User Login Success", 
    "File Upload Started", 
    "Payment Gateway Timeout", 
    "Data Sync Complete",
    "API Latency High",
    "Database Connection Established"
]

while True:
    time.sleep(2) # Update every 2 seconds

    # Check if stream is active
    if sliding_q.isActive and tumbling_q.isActive:
        
        # A. Fetch Aggregated Counts from Memory Tables
        # We use try/except because tables might be empty at startup
        try:
            # Get the count of window rows (Simulated Metric)
            df_s = spark.sql("SELECT count(*) as c FROM sliding").collect()
            df_t = spark.sql("SELECT count(*) as c FROM tumbling").collect()
            
            s_val = df_s[0]["c"] if df_s else 0
            t_val = df_t[0]["c"] if df_t else 0
            
        except Exception:
            s_val = 0
            t_val = 0

        # B. Calculate Derived Metrics (Simulated for Demo)
        # In a real app, you would calculate these from the raw stream
        current_throughput = 1000 + (s_val * 10) 
        current_latency = 80 + (s_val * 0.5)
        
        # C. Anomaly Logic
        # If the count spikes above a threshold, flag it!
        # (Adjust this 100 threshold if your stream is faster/slower)
        is_anomaly = s_val > 100 

        # D. Build the JSON Payload
        # This structure matches EXACTLY what dashboard.html expects
        metrics = {
            "timestamp": time.strftime("%H:%M:%S"),
            
            # KPI Cards
            "latency": round(current_latency, 2),
            "throughput": current_throughput,
            "accuracy": 95.5,  # Static for this demo
            
            # Chart Data (Must be single numbers, not lists)
            "sliding": s_val,
            "tumbling": t_val,
            
            # Log Table Data
            "message": random.choice(LOG_MESSAGES),
            "anomaly": is_anomaly,
            "status": "ANOMALY" if is_anomaly else "NORMAL"
        }

        # E. Atomic Write (Prevents Flask reading partial files)
        temp_file = "metrics.tmp"
        with open(temp_file, "w") as f:
            json.dump(metrics, f)
        
        # Rename is atomic on POSIX, safer on Windows than direct write
        os.replace(temp_file, "metrics.json")
        
        print(f"Updated metrics: Sliding={s_val} | Status={metrics['status']}")

    else:
        print("Stream stopped.")
        break