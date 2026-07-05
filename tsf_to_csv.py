"""
tsf_to_csv.py
=============
Converts the Monash Time Series Forecasting Archive (.tsf) file for the
"London Smart Meters" dataset into a tabular CSV with columns:

    series_name, timestamp, electricity_consumption_kwh

Dataset source : https://zenodo.org/records/4656091
Format spec    : Monash TSF format (Godahewa et al., 2021)

USAGE
-----
    python tsf_to_csv.py --input london_smart_meters_dataset_without_missing_values.tsf \
                          --output london_smart_meters.csv \
                          --max-series 200          # optional: limit for a manageable PoC subset

NOTES ON THE TSF FORMAT
------------------------
A .tsf file has two sections:

1. Metadata block — lines starting with '@', e.g.:
       @relation london_smart_meters
       @attribute series_name string
       @attribute start_timestamp date
       @frequency half_hourly
       @horizon 30
       @missing true
       @equallength false
       @data

2. Data block — one line per series, formatted as:
       <series_name>:<start_timestamp>:<value_1>,<value_2>,<value_3>,...

   Each value is a consumption reading spaced according to @frequency
   (30 minutes for this dataset) starting from <start_timestamp>.
   Missing values are encoded as '?'.

This script is a lightweight, dependency-free re-implementation of the
official Monash `convert_tsf_to_dataframe` loader, adapted to stream
values directly to CSV instead of building one large in-memory frame,
since the full file (5,560 households x ~40k half-hourly readings) is
too large to hold comfortably in memory on a laptop.
"""

import argparse
import csv
import re
from datetime import datetime, timedelta

FREQUENCY_TO_TIMEDELTA = {
    "half_hourly": timedelta(minutes=30),
    "hourly": timedelta(hours=1),
    "daily": timedelta(days=1),
    "weekly": timedelta(weeks=1),
}


def parse_tsf_metadata(fh):
    """Reads the leading '@' metadata block and returns (attributes, frequency)."""
    attributes = []
    frequency = "half_hourly"  # dataset default; overridden if @frequency is present
    line = fh.readline()
    while line:
        stripped = line.strip()
        if stripped.startswith("@"):
            parts = stripped.split()
            tag = parts[0].lower()
            if tag == "@attribute":
                # @attribute series_name string
                attributes.append((parts[1], parts[2]))
            elif tag == "@frequency":
                frequency = parts[1].lower()
            elif tag == "@data":
                break
        line = fh.readline()
    return attributes, frequency


def parse_data_line(line, frequency_delta):
    """
    Parses one @data line of the form:
        series_name:start_timestamp:v1,v2,v3,...
    Yields (series_name, timestamp, value) tuples, skipping missing ('?') values.
    """
    line = line.strip()
    if not line:
        return

    # The series name and start_timestamp are colon-separated; the value
    # list is the final field and itself contains no colons, so splitting
    # on ':' with maxsplit handles series names that could (rarely) contain
    # extra colon-separated metadata fields.
    parts = line.split(":")
    if len(parts) < 3:
        return

    series_name = parts[0].strip()
    start_timestamp_str = parts[1].strip()
    values_str = parts[-1].strip()

    try:
        start_timestamp = datetime.strptime(start_timestamp_str, "%Y-%m-%d %H-%M-%S")
    except ValueError:
        # Some Monash TSF exports use '%Y-%m-%d %H:%M:%S' instead
        start_timestamp = datetime.strptime(start_timestamp_str, "%Y-%m-%d %H:%M:%S")

    values = values_str.split(",")
    current_ts = start_timestamp
    for raw_value in values:
        raw_value = raw_value.strip()
        if raw_value != "?" and raw_value != "":
            yield series_name, current_ts, float(raw_value)
        current_ts = current_ts + frequency_delta


def convert(input_path, output_path, max_series=None):
    with open(input_path, "r", encoding="utf-8", errors="replace") as fh_in:
        _, frequency = parse_tsf_metadata(fh_in)
        delta = FREQUENCY_TO_TIMEDELTA.get(frequency, timedelta(minutes=30))

        with open(output_path, "w", newline="", encoding="utf-8") as fh_out:
            writer = csv.writer(fh_out)
            writer.writerow(["series_name", "timestamp", "electricity_consumption_kwh"])

            series_count = 0
            row_count = 0
            for line in fh_in:
                if not line.strip():
                    continue
                series_name = line.split(":", 1)[0].strip()

                if max_series is not None and series_count >= max_series:
                    break

                for name, ts, value in parse_data_line(line, delta):
                    writer.writerow([name, ts.strftime("%Y-%m-%d %H:%M:%S"), value])
                    row_count += 1

                series_count += 1
                if series_count % 500 == 0:
                    print(f"  processed {series_count} series / {row_count} rows so far...")

    print(f"Done. {series_count} series, {row_count} rows written to {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Convert London Smart Meters .tsf to CSV")
    parser.add_argument("--input", required=True, help="Path to the .tsf file")
    parser.add_argument("--output", required=True, help="Path to write the output .csv file")
    parser.add_argument(
        "--max-series",
        type=int,
        default=None,
        help="Optional cap on number of household series to convert (useful for a manageable PoC subset)",
    )
    args = parser.parse_args()
    convert(args.input, args.output, args.max_series)
