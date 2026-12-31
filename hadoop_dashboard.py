import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path

st.set_page_config(page_title="Hadoop Big Data Dashboard", layout="wide")
st.title("🚀 Hadoop + PySpark — Big Data Dashboard")
st.caption("5 Projects ka data HDFS se process ho kar yahan visualize ho raha hai")

# File location fix for Streamlit Cloud
base = Path(__file__).resolve().parent

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "📊 Ad Budget", "🧠 Sentiment", "🇵🇰 Pakistan Audience", "🎬 Scheduler", "🤖 XAI"
])

with tab1:
    st.header("Ad Budget Optimizer — Platform Performance")
    df = pd.read_csv(base / "spark_summary.csv")
    st.dataframe(df)
    fig = px.bar(df, x="platform", y=["CTR", "CVR"], barmode="group",
                 title="CTR vs CVR by Platform")
    st.plotly_chart(fig, use_container_width=True)
    fig2 = px.bar(df, x="platform", y="ROAS", title="ROAS by Platform")
    st.plotly_chart(fig2, use_container_width=True)

with tab2:
    st.header("Sentiment Project — Overall Sentiment")
    df = pd.read_csv(base / "sentiment_results_hdfs.csv")
    counts = df["sentiment"].value_counts().reset_index()
    counts.columns = ["sentiment", "count"]
    fig = px.pie(counts, names="sentiment", values="count",
                 title="Sentiment Distribution")
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(counts)

with tab3:
    st.header("Pakistan Social Audience — Clustering")
    df = pd.read_csv(base / "pakistan_clusters_hdfs.csv")
    counts = df["cluster"].value_counts().reset_index()
    counts.columns = ["cluster", "count"]
    fig = px.bar(counts, x="cluster", y="count", title="Cluster Distribution")
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(df.head(20))

with tab4:
    st.header("Product Video Scheduler")
    with open(base / "scheduler_summary_hdfs.txt", "r", encoding="utf-8") as f:
        st.text(f.read())

with tab5:
    st.header("XAI PROJECT — Dataset Summary")
    with open(base / "xai_summary_hdfs.txt", "r", encoding="utf-8") as f:
        st.text(f.read())
