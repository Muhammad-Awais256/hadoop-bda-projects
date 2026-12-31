# pakistan_cluster_spark.py
import os, sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
import time
from pyspark.sql import SparkSession
from pyspark.ml.feature import Tokenizer, HashingTF, IDF
from pyspark.ml.clustering import KMeans

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def main(input_path):
    start = time.time()
    spark = SparkSession.builder.appName("PakistanClustering").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    print(f"📂 Comments: {df.count()}")
    print(f"📋 Columns: {df.columns}")

    # text column detect karein
    if "comment_text" in df.columns:
        text_col = "comment_text"
    elif "comment" in df.columns:
        text_col = "comment"
    else:
        text_col = df.columns[0]

    tokenizer = Tokenizer(inputCol=text_col, outputCol="words")
    words = tokenizer.transform(df)

    hashingTF = HashingTF(inputCol="words", outputCol="rawFeatures", numFeatures=500)
    featurized = hashingTF.transform(words)

    idf = IDF(inputCol="rawFeatures", outputCol="features")
    idfModel = idf.fit(featurized)
    rescaled = idfModel.transform(featurized)

    kmeans = KMeans(featuresCol="features", predictionCol="cluster", k=7, seed=42)
    model = kmeans.fit(rescaled)
    predictions = model.transform(rescaled)

    print("\n" + "="*60)
    print("📊 CLUSTER COUNTS")
    print("="*60)
    predictions.groupBy("cluster").count().show()

    out = os.path.expanduser("~/bda_temp/pakistan_clusters_hdfs.csv")
    predictions.select("cluster", text_col).toPandas().to_csv(out, index=False)
    print(f"\n✅ Saved: {out}")
    print(f"⏱️ Time: {time.time() - start:.2f}s")
    spark.stop()

if __name__ == "__main__":
    main(sys.argv[1])
