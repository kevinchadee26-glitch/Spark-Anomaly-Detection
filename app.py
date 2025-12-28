import os
import shutil
import json
import matplotlib
matplotlib.use('Agg') # Set backend to non-interactive
import matplotlib.pyplot as plt
from flask import Flask, render_template, request, redirect, url_for

# Spark Imports
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, DoubleType, FloatType
from pyspark.sql.functions import col, isnan, when, count, lit
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml import Pipeline

app = Flask(__name__)

# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------
UPLOAD_FOLDER = "uploads"
STATIC_FOLDER = "static"
os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(STATIC_FOLDER, exist_ok=True)

# ---------------------------------------------------------
# SPARK SESSION
# ---------------------------------------------------------
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("BatchDatasetProcessing") \
    .config("spark.ui.enabled", "false") \
    .config("spark.sql.warehouse.dir", "file:///C:/temp") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ---------------------------------------------------------
# ROUTES
# ---------------------------------------------------------

@app.route("/")
def home():
    return render_template("home.html")

@app.route("/streaming")
def streaming_dashboard():
    return render_template("index.html")

@app.route("/metrics")
def metrics():
    try:
        with open("metrics.json") as f:
            return f.read()
    except FileNotFoundError:
        return {"error": "No metrics yet."}, 404

# ---------------------------------------------------------
# BATCH UPLOAD (With Basic Cleaning)
# ---------------------------------------------------------
@app.route("/upload", methods=["GET", "POST"])
def upload():
    results = None
    
    if request.method == "POST":
        if 'dataset' not in request.files:
            return "No file uploaded"
        
        file = request.files["dataset"]
        if file.filename == '':
            return "No file selected"

        filepath = os.path.join(UPLOAD_FOLDER, file.filename)
        file.save(filepath)

        # 1. Load Data
        df = spark.read.csv(filepath, header=True, inferSchema=True)
        
        row_count = df.count()
        col_count = len(df.columns)

        # 2. Basic Cleaning (Drop Nulls)
        cleaned_df = df.dropna()
        cleaned_rows = cleaned_df.count()

        # 3. RDD Requirement (Calculate Avg Bytes)
        avg_bytes_rdd = 0
        if "bytes_transferred" in cleaned_df.columns and cleaned_rows > 0:
            rdd = cleaned_df.rdd
            # Safe parsing for RDD to avoid crashes
            def safe_parse(row):
                try:
                    val = row["bytes_transferred"]
                    return float(val) if val is not None else 0.0
                except:
                    return 0.0
            
            total_bytes = rdd.map(safe_parse).reduce(lambda x, y: x + y)
            avg_bytes_rdd = round(total_bytes / cleaned_rows, 2)
        
        # 4. Store in Memory
        cleaned_df.createOrReplaceTempView("batch_data")
        cleaned_df.cache()
        
        results = {
            "rows_before": row_count,
            "rows_after": cleaned_rows,
            "columns": col_count,
            "avg_bytes_rdd": avg_bytes_rdd,
            "preview": cleaned_df.limit(5).toPandas().to_html(classes="table", index=False),
            "summary": cleaned_df.describe().toPandas().to_html(classes="table", index=False)
        }

    return render_template("upload.html", results=results)

# ---------------------------------------------------------
# BATCH ANALYTICS (With NUCLEAR CLEANING)
# ---------------------------------------------------------
@app.route("/train_model", methods=["POST"])
def train_model():
    
    if not spark.catalog.tableExists("batch_data"):
        return "<h3>Error: No data in memory. Please upload a CSV first.</h3><a href='/upload'>Go Back</a>"

    try:
        # 1. Load from Memory
        df = spark.table("batch_data")
        
        # 2. Identify Numeric Columns
        # We assume any column that ISN'T 'id' or 'timestamp' is a feature
        numeric_cols = [
            f.name for f in df.schema.fields 
            if isinstance(f.dataType, (IntegerType, DoubleType, FloatType))
        ]
        # Exclude IDs and Timestamps to avoid bias
        numeric_cols = [c for c in numeric_cols if "id" not in c.lower() and "time" not in c.lower()]

        if not numeric_cols:
             return "<h3>Error: No numeric columns found for clustering.</h3>"

        # ---------------------------------------------------------
        # THE NUCLEAR FIX: Force Cast & Drop NaN/Inf
        # ---------------------------------------------------------
        # This ensures inputs are valid Doubles before the vector assembler sees them
        clean_df = df
        for col_name in numeric_cols:
            # Cast to Double (handles integers/strings)
            clean_df = clean_df.withColumn(col_name, col(col_name).cast("double"))
            
            # Filter out Nulls
            clean_df = clean_df.filter(col(col_name).isNotNull())
            
            # Filter out NaNs
            clean_df = clean_df.filter(~isnan(col(col_name)))
            
            # Filter out Infinity (The hidden crasher)
            # Note: Spark SQL doesn't have isInf, so we compare strictly
            clean_df = clean_df.filter(col(col_name) != float("inf"))
            clean_df = clean_df.filter(col(col_name) != float("-inf"))

        # Check if we have data left
        if clean_df.count() == 0:
            return "<h3>Error: Data cleaning removed all rows. Check your dataset for corruption.</h3>"
        # ---------------------------------------------------------

        # 3. ML Pipeline
        assembler = VectorAssembler(inputCols=numeric_cols, outputCol="features_raw")
        scaler = StandardScaler(inputCol="features_raw", outputCol="features")
        kmeans = KMeans(featuresCol="features", k=3, seed=1)
        
        pipeline = Pipeline(stages=[assembler, scaler, kmeans])
        
        model = pipeline.fit(clean_df) # Train on the ULTRA-CLEAN dataframe
        predictions = model.transform(clean_df)
        
        # 4. Visualization
        plot_url = None
        if len(numeric_cols) >= 2:
            try:
                # Sample cautiously
                plot_data = predictions.select(numeric_cols + ["prediction"]).sample(False, 0.1).limit(500).toPandas()
                
                if not plot_data.empty:
                    x_col = numeric_cols[0]
                    y_col = numeric_cols[1]
                    
                    plt.figure(figsize=(10, 6))
                    scatter = plt.scatter(
                        plot_data[x_col], 
                        plot_data[y_col], 
                        c=plot_data["prediction"], 
                        cmap='viridis', 
                        alpha=0.6, 
                        edgecolors='w'
                    )
                    plt.title(f"Cluster Visualization: {x_col} vs {y_col}")
                    plt.xlabel(x_col)
                    plt.ylabel(y_col)
                    plt.colorbar(scatter, label="Cluster ID")
                    plt.grid(True, linestyle='--', alpha=0.5)
                    
                    plot_path = os.path.join(STATIC_FOLDER, "cluster_plot.png")
                    plt.savefig(plot_path)
                    plt.close()
                    plot_url = "cluster_plot.png"
            except Exception as e:
                print(f"Plotting error: {e}")

        # 5. Results Extraction
        cluster_counts = predictions.groupBy("prediction").count().orderBy("prediction")
        counts_html = cluster_counts.toPandas().to_html(classes="table", index=False)
        
        centers = model.stages[-1].clusterCenters()
        centers_data = []
        for i, center in enumerate(centers):
            vals = [round(x, 2) for x in center]
            profile_dict = dict(zip(numeric_cols, vals))
            centers_data.append({"cluster_id": i, "profile": profile_dict})

        return render_template("results.html", 
                             counts=counts_html, 
                             centers=centers_data,
                             plot_url=plot_url)

    except Exception as e:
        import traceback
        return f"<h1>Spark ML Error</h1><pre>{str(e)}</pre><br><pre>{traceback.format_exc()}</pre>"

if __name__ == "__main__":
    app.run(debug=True, use_reloader=False, port=5000, threaded=True)