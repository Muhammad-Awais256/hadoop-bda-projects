# xai_spark.py
import os, sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
import time
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def main():
    start = time.time()
    spark = SparkSession.builder.appName("XAISpark").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    X_train = spark.read.parquet("hdfs://localhost:9000/bda/input/X_train.parquet")
    y_train = spark.read.parquet("hdfs://localhost:9000/bda/input/y_train.parquet")
    X_test  = spark.read.parquet("hdfs://localhost:9000/bda/input/X_test.parquet")
    y_test  = spark.read.parquet("hdfs://localhost:9000/bda/input/y_test.parquet")

    print("="*60)
    print("📊 XAI PROJECT DATA SUMMARY")
    print("="*60)
    print(f"X_train: {X_train.count()} rows, {len(X_train.columns)} cols")
    print(f"X_test : {X_test.count()} rows, {len(X_test.columns)} cols")
    print(f"y_train: {y_train.count()} rows")
    print(f"y_test : {y_test.count()} rows")
    print("\nColumns:", X_train.columns)
    print("\nSample X_train:")
    X_train.show(5, truncate=False)

    out = os.path.expanduser("~/bda_temp/xai_summary_hdfs.txt")
    with open(out, "w", encoding="utf-8") as f:
        f.write(f"X_train: {X_train.count()} rows, {len(X_train.columns)} cols\n")
        f.write(f"X_test: {X_test.count()} rows, {len(X_test.columns)} cols\n")
        f.write(f"y_train: {y_train.count()} rows\n")
        f.write(f"y_test: {y_test.count()} rows\n")
        f.write(f"Columns: {X_train.columns}\n")
    print(f"\n✅ Saved: {out}")
    print(f"⏱️ Time: {time.time() - start:.2f}s")
    spark.stop()

if __name__ == "__main__":
    main()

