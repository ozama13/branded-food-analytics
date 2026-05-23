{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": 0,
   "metadata": {
    "application/vnd.databricks.v1+cell": {
     "cellMetadata": {
      "byteLimit": 2048000,
      "rowLimit": 10000
     },
     "inputWidgets": {},
     "nuid": "43bd16f1-75be-48f0-b625-8daf755b6d24",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "import boto3\n",
    "import json\n",
    "import pandas as pd\n",
    "from datetime import datetime\n",
    "\n",
    "# Configure S3 access\n",
    "ACCESS_KEY = \"***REMOVED***F\"\n",
    "SECRET_KEY = \"x8YQOYo1fgeXBHrAI6FOqAyjry1Ga1fmAz074Hx5\"\n",
    "BUCKET = \"retail-product-analytics\"\n",
    "DATE = \"2026-05-22\"\n",
    "\n",
    "CATEGORIES = [\n",
    "    'snacks',\n",
    "    'beverages',\n",
    "    'dairy',\n",
    "    'cereals',\n",
    "    'baby-foods'\n",
    "]\n",
    "\n",
    "s3 = boto3.client(\n",
    "    's3',\n",
    "    aws_access_key_id=ACCESS_KEY,\n",
    "    aws_secret_access_key=SECRET_KEY,\n",
    "    region_name='us-east-1'\n",
    ")\n",
    "\n",
    "all_products = []\n",
    "\n",
    "for category in CATEGORIES:\n",
    "    key = f\"raw/{category}/date={DATE}/products.json\"\n",
    "    print(f\"Reading {category}...\")\n",
    "    \n",
    "    obj = s3.get_object(Bucket=BUCKET, Key=key)\n",
    "    products = json.loads(obj['Body'].read())\n",
    "    \n",
    "    # Tag each record with its category\n",
    "    for p in products:\n",
    "        p['ingestion_category'] = category\n",
    "    \n",
    "    all_products.extend(products)\n",
    "    print(f\"  {len(products)} products loaded\")\n",
    "\n",
    "print(f\"\\nTotal products: {len(all_products)}\")\n",
    "\n",
    "# Convert to Spark DataFrame\n",
    "df = spark.createDataFrame(pd.DataFrame(all_products))\n",
    "df.printSchema()\n",
    "display(df)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 0,
   "metadata": {
    "application/vnd.databricks.v1+cell": {
     "cellMetadata": {
      "byteLimit": 2048000,
      "rowLimit": 10000
     },
     "inputWidgets": {},
     "nuid": "216bf0e4-4c94-4c92-95ce-1b6704d8ab7a",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "from pyspark.sql.types import NullType, ArrayType\n",
    "from pyspark.sql import functions as F\n",
    "\n",
    "# Drop columns with NullType including nested NullType in ArrayType\n",
    "null_cols = [\n",
    "    field.name for field in df.schema.fields\n",
    "    if isinstance(field.dataType, NullType) or \n",
    "    (isinstance(field.dataType, ArrayType) and isinstance(field.dataType.elementType, NullType))\n",
    "]\n",
    "\n",
    "print(f\"Dropping null columns: {null_cols}\")\n",
    "df_clean = df.drop(*null_cols)\n",
    "\n",
    "# Write to Bronze Delta table\n",
    "df_clean.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .saveAsTable(\"bronze_food_products\")\n",
    "\n",
    "print(f\"Bronze table created with {df_clean.count()} records!\")\n",
    "\n",
    "# Verify\n",
    "spark.sql(\"SELECT COUNT(*) as total_records FROM bronze_food_products\").show()\n",
    "spark.sql(\"SELECT DISTINCT ingestion_category FROM bronze_food_products\").show()"
   ]
  }
 ],
 "metadata": {
  "application/vnd.databricks.v1+notebook": {
   "computePreferences": null,
   "dashboards": [],
   "environmentMetadata": {
    "base_environment": "",
    "environment_version": "5"
   },
   "inputWidgetPreferences": null,
   "language": "python",
   "notebookMetadata": {
    "pythonIndentUnit": 4
   },
   "notebookName": "00_mount_s3",
   "widgets": {}
  },
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 0
}