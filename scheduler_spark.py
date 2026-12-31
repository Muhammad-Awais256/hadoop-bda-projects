# scheduler_spark.py
import os, sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
import time
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def main():
    start = time.time()
    spark = SparkSession.builder.appName("SchedulerSpark").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    videos = spark.read.csv("hdfs://localhost:9000/bda/input/videos.csv", header=True, inferSchema=True)
    schedules = spark.read.csv("hdfs://localhost:9000/bda/input/schedules.csv", header=True, inferSchema=True)

    print("="*60)
    print("📊 VIDEOS TABLE")
    print("="*60)
    videos.show(truncate=False)

    print("\n" + "="*60)
    print("📊 SCHEDULES TABLE")
    print("="*60)
    schedules.show(truncate=False)

    print(f"\n📈 Videos count: {videos.count()}")
    print(f"📈 Schedules count: {schedules.count()}")
    print(f"📋 Video columns: {videos.columns}")
    print(f"📋 Schedule columns: {schedules.columns}")

    out = os.path.expanduser("~/bda_temp/scheduler_summary_hdfs.txt")
    with open(out, "w", encoding="utf-8") as f:
        f.write(f"Videos count: {videos.count()}\n")
        f.write(f"Schedules count: {schedules.count()}\n")
        f.write(f"Video columns: {videos.columns}\n")
        f.write(f"Schedule columns: {schedules.columns}\n")
        f.write("\nVideos data:\n")
        f.write(videos.toPandas().to_string(index=False) + "\n")
    print(f"\n✅ Saved: {out}")
    print(f"⏱️ Time: {time.time() - start:.2f}s")
    spark.stop()

if __name__ == "__main__":
    main()
