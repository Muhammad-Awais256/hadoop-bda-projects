# sentiment_spark.py
import os, sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import StringType
from textblob import TextBlob

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def get_sentiment(text):
    try:
        polarity = TextBlob(str(text)).sentiment.polarity
        if polarity > 0.05:
            return 'Positive'
        elif polarity < -0.05:
            return 'Negative'
        else:
            return 'Neutral'
    except:
        return 'Neutral'

sentiment_udf = udf(get_sentiment, StringType())

def main(input_path):
    start = time.time()
    spark = SparkSession.builder.appName("SentimentSpark").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    print(f"📂 Comments: {df.count()}")
    print(f"📋 Columns: {df.columns}")

    # text column detect karein
    if "clean_comment" in df.columns:
        text_col = "clean_comment"
    elif "comment" in df.columns:
        text_col = "comment"
    else:
        text_col = df.columns[0]

    df = df.withColumn("sentiment", sentiment_udf(col(text_col)))

    print("\n" + "="*60)
    print("📊 OVERALL SENTIMENT")
    print("="*60)
    df.groupBy("sentiment").count().show()

    if "channel_name" in df.columns:
        print("\n" + "="*60)
        print("📊 CHANNEL-WISE SENTIMENT")
        print("="*60)
        df.groupBy("channel_name", "sentiment").count().show()

    out = os.path.expanduser("~/bda_temp/sentiment_results_hdfs.csv")
    df.select(text_col, "sentiment").toPandas().to_csv(out, index=False)
    print(f"\n✅ Saved: {out}")
    print(f"⏱️ Time: {time.time() - start:.2f}s")
    spark.stop()

if __name__ == "__main__":
    main(sys.argv[1])
