"""
pyspark_eda.py
==============
PySpark job intended to run on a Google Cloud Dataproc cluster (Spark on
YARN), or on Dataproc Serverless.

Reads the converted London Smart Meters CSV from Google Cloud Storage (GCS),
performs the exploratory data analysis required for the MetroEnergy Solutions
PoC, and writes the aggregated results back to GCS as CSV — ready to be
queried by BigQuery and visualised in Looker Studio.

SUBMIT EXAMPLE (Dataproc cluster)
------------------------------------
    gcloud dataproc jobs submit pyspark \
        gs://mes-smart-meter-data/scripts/pyspark_eda.py \
        --cluster=mes-smartmeter-cluster --region=europe-west2 \
        -- \
        --input  gs://mes-smart-meter-data/raw/london_smart_meters.csv \
        --output gs://mes-smart-meter-data/processed/

SUBMIT EXAMPLE (Dataproc Serverless -- no cluster to manage)
---------------------------------------------------------------
    gcloud dataproc batches submit pyspark \
        gs://mes-smart-meter-data/scripts/pyspark_eda.py \
        --region=europe-west2 --batch=mes-smartmeter-batch \
        -- \
        --input  gs://mes-smart-meter-data/raw/london_smart_meters.csv \
        --output gs://mes-smart-meter-data/processed/

Dataproc images ship with the GCS connector preinstalled, so gs:// paths
work natively in Spark's read/write calls -- no extra configuration needed.

OUTPUTS WRITTEN
----------------
  {output}/daily_consumption/        daily total kWh per household
  {output}/monthly_consumption/      monthly total kWh per household
  {output}/peak_hours/               average consumption by hour-of-day (all households)
  {output}/household_comparison/     per-household summary ranking
  {output}/summary_statistics/       overall descriptive statistics
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark_session():
    return (
        SparkSession.builder
        .appName("MES-LondonSmartMeters-EDA")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )


def load_data(spark, input_path):
    schema_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_path)
    )
    df = (
        schema_df
        .withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("electricity_consumption_kwh", F.col("electricity_consumption_kwh").cast("double"))
        .dropna(subset=["series_name", "timestamp", "electricity_consumption_kwh"])
        .withColumn("date", F.to_date("timestamp"))
        .withColumn("year_month", F.date_format("timestamp", "yyyy-MM"))
        .withColumn("hour_of_day", F.hour("timestamp"))
    )
    return df


def daily_consumption(df):
    return (
        df.groupBy("series_name", "date")
        .agg(F.sum("electricity_consumption_kwh").alias("total_kwh"))
        .orderBy("series_name", "date")
    )


def monthly_consumption(df):
    return (
        df.groupBy("series_name", "year_month")
        .agg(F.sum("electricity_consumption_kwh").alias("total_kwh"))
        .orderBy("series_name", "year_month")
    )


def peak_usage_hours(df):
    return (
        df.groupBy("hour_of_day")
        .agg(F.avg("electricity_consumption_kwh").alias("avg_kwh"))
        .orderBy("hour_of_day")
    )


def household_comparison(df):
    return (
        df.groupBy("series_name")
        .agg(
            F.sum("electricity_consumption_kwh").alias("total_kwh"),
            F.avg("electricity_consumption_kwh").alias("avg_kwh_per_reading"),
            F.max("electricity_consumption_kwh").alias("max_kwh_reading"),
            F.count("*").alias("num_readings"),
        )
        .orderBy(F.desc("total_kwh"))
    )


def summary_statistics(df):
    return df.select("electricity_consumption_kwh").summary(
        "count", "mean", "stddev", "min", "25%", "50%", "75%", "max"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="GCS path to the converted CSV (gs://...)")
    parser.add_argument("--output", required=True, help="GCS prefix to write aggregated outputs (gs://...)")
    args = parser.parse_args()

    spark = build_spark_session()
    df = load_data(spark, args.input)
    df.cache()

    print(f"Total readings loaded: {df.count()}")
    print(f"Distinct households: {df.select('series_name').distinct().count()}")

    daily_consumption(df).write.mode("overwrite").option("header", "true") \
        .csv(f"{args.output.rstrip('/')}/daily_consumption/")

    monthly_consumption(df).write.mode("overwrite").option("header", "true") \
        .csv(f"{args.output.rstrip('/')}/monthly_consumption/")

    peak_usage_hours(df).write.mode("overwrite").option("header", "true") \
        .csv(f"{args.output.rstrip('/')}/peak_hours/")

    household_comparison(df).write.mode("overwrite").option("header", "true") \
        .csv(f"{args.output.rstrip('/')}/household_comparison/")

    summary_statistics(df).write.mode("overwrite").option("header", "true") \
        .csv(f"{args.output.rstrip('/')}/summary_statistics/")

    print("EDA aggregation complete. Results written to:", args.output)
    spark.stop()


if __name__ == "__main__":
    main()
