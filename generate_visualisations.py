"""
generate_visualisations.py
===========================
Reads the aggregated CSV outputs produced by pyspark_eda.py (downloaded
locally, or queried via BigQuery and exported) and produces the chart
images used in the report:

  fig_daily_consumption.png       total daily kWh, aggregated across households
  fig_monthly_consumption.png     total monthly kWh trend
  fig_peak_hours.png              average consumption by hour of day
  fig_household_comparison.png    top 15 households by total consumption

USAGE
-----
    python generate_visualisations.py --data-dir ./processed --out-dir ./figures

Expects --data-dir to contain the five sub-folders written by the Spark
job (each holding Spark's part-*.csv shards), OR single flat CSV files
with the same names if you exported query results from BigQuery instead.
"""

import argparse
import glob
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def load_spark_output(data_dir, subfolder):
    pattern = os.path.join(data_dir, subfolder, "part-*.csv")
    files = glob.glob(pattern)
    if not files:
        # fall back to a flat file, e.g. exported from BigQuery
        flat_path = os.path.join(data_dir, f"{subfolder}.csv")
        if os.path.exists(flat_path):
            return pd.read_csv(flat_path)
        raise FileNotFoundError(f"No data found for {subfolder} in {data_dir}")
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def plot_daily_consumption(df, out_dir):
    daily_total = df.groupby("date")["total_kwh"].sum().reset_index()
    daily_total["date"] = pd.to_datetime(daily_total["date"])
    daily_total = daily_total.sort_values("date")

    plt.figure(figsize=(10, 4.5))
    plt.plot(daily_total["date"], daily_total["total_kwh"], linewidth=1)
    plt.title("Total Daily Electricity Consumption Across Households")
    plt.xlabel("Date")
    plt.ylabel("Total Consumption (kWh)")
    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "fig_daily_consumption.png"), dpi=150)
    plt.close()


def plot_monthly_consumption(df, out_dir):
    monthly_total = df.groupby("year_month")["total_kwh"].sum().reset_index()
    monthly_total = monthly_total.sort_values("year_month")

    plt.figure(figsize=(10, 4.5))
    plt.bar(monthly_total["year_month"], monthly_total["total_kwh"])
    plt.title("Total Monthly Electricity Consumption Across Households")
    plt.xlabel("Month")
    plt.ylabel("Total Consumption (kWh)")
    plt.xticks(rotation=60, ha="right", fontsize=7)
    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "fig_monthly_consumption.png"), dpi=150)
    plt.close()


def plot_peak_hours(df, out_dir):
    df = df.sort_values("hour_of_day")
    plt.figure(figsize=(8, 4.5))
    plt.bar(df["hour_of_day"], df["avg_kwh"])
    plt.title("Average Electricity Consumption by Hour of Day")
    plt.xlabel("Hour of Day (0-23)")
    plt.ylabel("Average Consumption (kWh)")
    plt.xticks(range(0, 24))
    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "fig_peak_hours.png"), dpi=150)
    plt.close()


def plot_household_comparison(df, out_dir, top_n=15):
    top = df.sort_values("total_kwh", ascending=False).head(top_n)
    plt.figure(figsize=(9, 5))
    plt.barh(top["series_name"], top["total_kwh"])
    plt.title(f"Top {top_n} Households by Total Electricity Consumption")
    plt.xlabel("Total Consumption (kWh)")
    plt.gca().invert_yaxis()
    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "fig_household_comparison.png"), dpi=150)
    plt.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    daily = load_spark_output(args.data_dir, "daily_consumption")
    monthly = load_spark_output(args.data_dir, "monthly_consumption")
    peak = load_spark_output(args.data_dir, "peak_hours")
    households = load_spark_output(args.data_dir, "household_comparison")

    plot_daily_consumption(daily, args.out_dir)
    plot_monthly_consumption(monthly, args.out_dir)
    plot_peak_hours(peak, args.out_dir)
    plot_household_comparison(households, args.out_dir)

    print(f"Figures written to {args.out_dir}")


if __name__ == "__main__":
    main()
