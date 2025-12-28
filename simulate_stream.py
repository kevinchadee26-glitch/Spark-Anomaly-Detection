import json
import time
import math
import random
import os

print(">>> STARTING STREAM SIMULATOR")
print(">>> Generating synthetic traffic patterns for Dashboard...")
print(">>> Press Ctrl+C to stop.")

t = 0
while True:
    try:
        # Generate Sine Wave pattern
        sliding_val = int(50 + 40 * math.sin(t * 0.2))
        tumbling_val = sliding_val + random.randint(-10, 10)
        if tumbling_val < 0: tumbling_val = 0

        # Random Anomaly (5% chance)
        is_anomaly = False
        status = "NORMAL"
        if random.random() > 0.95: 
            sliding_val += 150 
            is_anomaly = True
            status = "ANOMALY"

        # Build Data
        metrics = {
            "timestamp": time.strftime("%H:%M:%S"),
            "latency": round(random.uniform(20, 150), 2),
            "throughput": 1000 + sliding_val * 10,
            "accuracy": 98.5,
            "sliding": sliding_val,
            "tumbling": tumbling_val,
            "message": "Processing Batch ID: " + str(1000 + t),
            "anomaly": is_anomaly,
            "status": status
        }

        # Atomic Write
        temp_file = "metrics.tmp"
        with open(temp_file, "w") as f:
            json.dump(metrics, f)

        if os.path.exists("metrics.json"):
            os.remove("metrics.json")
        os.rename(temp_file, "metrics.json")

        print(f"Time: {metrics['timestamp']} | Sliding: {sliding_val} | Status: {status}")
        t += 1
        time.sleep(1)

    except KeyboardInterrupt:
        break
    except Exception as e:
        print(f"Error: {e}")