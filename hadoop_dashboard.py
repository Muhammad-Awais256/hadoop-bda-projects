import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path

st.set_page_config(page_title="Hadoop Big Data Dashboard", layout="wide")
st.title("🚀 Hadoop + PySpark — Big Data Dashboard")
st.caption("5 Projects ka data HDFS se process ho kar yahan visualize ho raha hai")

base = Path(__file__).resolve().parent

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "📊 Ad Budget", "🧠 Sentiment", "🇵🇰 Pakistan Audience", "🎬 Scheduler", "🤖 XAI"
])

with tab1:
    st.header("Ad Budget Optimizer — Platform Performance")
    try:
        df = pd.read_csv(base / "spark_summary.csv")
        st.dataframe(df)
        fig = px.bar(df, x="platform", y=["CTR", "CVR"], barmode="group",
                     title="CTR vs CVR by Platform")
        st.plotly_chart(fig, use_container_width=True)
        fig2 = px.bar(df, x="platform", y="ROAS", title="ROAS by Platform")
        st.plotly_chart(fig2, use_container_width=True)
    except FileNotFoundError:
        st.error("spark_summary.csv nahi mili. Pehle file upload karein.")

with tab2:
    st.header("Sentiment Project — Overall Sentiment")
    try:
        df = pd.read_csv(base / "sentiment_results_hdfs.csv")
        counts = df["sentiment"].value_counts().reset_index()
        counts.columns = ["sentiment", "count"]
        fig = px.pie(counts, names="sentiment", values="count",
                     title="Sentiment Distribution")
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(counts)
    except FileNotFoundError:
        st.error("sentiment_results_hdfs.csv nahi mili.")

with tab3:
    st.header("Pakistan Social Audience — Clustering")
    try:
        df = pd.read_csv(base / "pakistan_clusters_hdfs.csv")
        counts = df["cluster"].value_counts().reset_index()
        counts.columns = ["cluster", "count"]
        fig = px.bar(counts, x="cluster", y="count", title="Cluster Distribution")
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(df.head(20))
    except FileNotFoundError:
        st.error("pakistan_clusters_hdfs.csv nahi mili.")

with tab4:
    st.header("Product Video Scheduler")
    try:
        with open(base / "scheduler_summary_hdfs.txt", "r", encoding="utf-8") as f:
            st.text(f.read())
    except FileNotFoundError:
        st.error("scheduler_summary_hdfs.txt nahi mili.")

with tab5:
    st.header("XAI PROJECT — Dataset Summary")
    try:
        with open(base / "xai_summary_hdfs.txt", "r", encoding="utf-8") as f:
            st.text(f.read())
    except FileNotFoundError:
        st.error("xai_summary_hdfs.txt nahi mili.")
