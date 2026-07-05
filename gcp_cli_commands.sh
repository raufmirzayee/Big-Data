#!/bin/bash
# ============================================================================
# gcp_cli_commands.sh
# Reference gcloud / bq / gsutil commands for provisioning the MetroEnergy
# Solutions smart-meter pipeline PoC on Google Cloud Platform. Run these
# individually (not as a blind script) — substitute your own project ID,
# region, and unique bucket name.
#
# Prerequisite: gcloud CLI installed and authenticated (`gcloud init` /
# `gcloud auth login`), with a project that has billing enabled and the
# following APIs turned on: Cloud Storage, BigQuery, Dataproc, Dataplex,
# Data Catalog.
# ============================================================================

PROJECT_ID="mes-smartmeter-poc"
REGION="europe-west2"          # London region
BUCKET="mes-smart-meter-data-<your-unique-suffix>"
BQ_DATASET="mes_smartmeter_ds"
BQ_TABLE="london_smart_meters"
DATAPROC_CLUSTER="mes-smartmeter-cluster"

gcloud config set project $PROJECT_ID

# ---------------------------------------------------------------------------
# 0. Enable required APIs
# ---------------------------------------------------------------------------
gcloud services enable \
  storage.googleapis.com \
  bigquery.googleapis.com \
  dataproc.googleapis.com \
  dataplex.googleapis.com \
  datacatalog.googleapis.com

# ---------------------------------------------------------------------------
# 1. Create the GCS bucket and folder structure
# ---------------------------------------------------------------------------
gsutil mb -l $REGION -b on gs://$BUCKET

# "Folders" in GCS are just key prefixes; touching a placeholder object
# creates the visual structure in the console.
touch /tmp/.keep
gsutil cp /tmp/.keep gs://$BUCKET/raw/.keep
gsutil cp /tmp/.keep gs://$BUCKET/processed/.keep
gsutil cp /tmp/.keep gs://$BUCKET/scripts/.keep
gsutil cp /tmp/.keep gs://$BUCKET/bq-temp/.keep

# Enable default encryption with a customer-managed key (CMEK) — optional,
# GCS encrypts at rest by default with Google-managed keys even without this.
# gsutil kms encryption -k projects/$PROJECT_ID/locations/$REGION/keyRings/mes-keyring/cryptoKeys/mes-key gs://$BUCKET

# Block public access (uniform bucket-level access + public access prevention)
gsutil uniformbucketlevelaccess set on gs://$BUCKET
gcloud storage buckets update gs://$BUCKET --public-access-prevention

# ---------------------------------------------------------------------------
# 2. Upload the converted dataset and PySpark script
# ---------------------------------------------------------------------------
gsutil cp ./london_smart_meters.csv gs://$BUCKET/raw/london_smart_meters.csv
gsutil cp ./code/pyspark_eda.py gs://$BUCKET/scripts/pyspark_eda.py

# ---------------------------------------------------------------------------
# 3. Create the BigQuery dataset
# ---------------------------------------------------------------------------
bq mk --location=$REGION --dataset $PROJECT_ID:$BQ_DATASET

# ---------------------------------------------------------------------------
# 4. Register schema — two options:
#
# Option A: Load the CSV as a native BigQuery table (simplest for a PoC)
# ---------------------------------------------------------------------------
bq load \
  --source_format=CSV \
  --skip_leading_rows=1 \
  --autodetect \
  $PROJECT_ID:$BQ_DATASET.$BQ_TABLE \
  gs://$BUCKET/raw/london_smart_meters.csv

# Option B: Register the GCS files as a Dataplex asset for automated
# discovery/cataloguing, then query via a BigLake external table
# ---------------------------------------------------------------------------
# gcloud dataplex lakes create mes-lake --location=$REGION
# gcloud dataplex zones create mes-raw-zone --lake=mes-lake --location=$REGION \
#   --resource-location-type=SINGLE_REGION --type=RAW
# gcloud dataplex assets create mes-raw-asset --lake=mes-lake --zone=mes-raw-zone \
#   --location=$REGION --resource-type=STORAGE_BUCKET \
#   --resource-name="projects/$PROJECT_ID/buckets/$BUCKET" \
#   --discovery-enabled

# Confirm the table/schema was created
bq show $PROJECT_ID:$BQ_DATASET.$BQ_TABLE

# ---------------------------------------------------------------------------
# 5. Run a query non-interactively (equivalent of an Athena query execution)
# ---------------------------------------------------------------------------
bq query --use_legacy_sql=false \
  "SELECT COUNT(*) FROM \`$PROJECT_ID.$BQ_DATASET.$BQ_TABLE\`;"

# ---------------------------------------------------------------------------
# 6. Launch a Dataproc cluster and submit the PySpark processing job
# ---------------------------------------------------------------------------
gcloud dataproc clusters create $DATAPROC_CLUSTER \
  --region=$REGION \
  --single-node \
  --master-machine-type=n2-standard-4 \
  --image-version=2.2-debian12 \
  --enable-component-gateway

gcloud dataproc jobs submit pyspark \
  gs://$BUCKET/scripts/pyspark_eda.py \
  --cluster=$DATAPROC_CLUSTER \
  --region=$REGION \
  -- \
  --input gs://$BUCKET/raw/london_smart_meters.csv \
  --output gs://$BUCKET/processed/

# Alternative: Dataproc Serverless (no cluster to manage or tear down)
# gcloud dataproc batches submit pyspark \
#   gs://$BUCKET/scripts/pyspark_eda.py \
#   --region=$REGION \
#   --batch=mes-smartmeter-batch \
#   -- --input gs://$BUCKET/raw/london_smart_meters.csv --output gs://$BUCKET/processed/

# ---------------------------------------------------------------------------
# 7. Tear down (cost control) once the PoC evidence has been captured
# ---------------------------------------------------------------------------
gcloud dataproc clusters delete $DATAPROC_CLUSTER --region=$REGION --quiet
# bq rm -r -d $PROJECT_ID:$BQ_DATASET     # optional cleanup
