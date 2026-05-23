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
     "nuid": "1b29e5e0-191a-4bbf-ae44-27919bdca600",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "from pyspark.sql import functions as F\n",
    "\n",
    "# Read from Bronze\n",
    "df = spark.table(\"bronze_food_products\")\n",
    "\n",
    "# Select the most useful columns\n",
    "df_silver = df.select(\n",
    "    \"fdcId\",\n",
    "    \"description\",\n",
    "    \"brandOwner\",\n",
    "    \"brandName\",\n",
    "    \"ingredients\",\n",
    "    \"marketCountry\",\n",
    "    \"foodCategory\",\n",
    "    \"ingestion_category\",\n",
    "    \"servingSize\",\n",
    "    \"servingSizeUnit\",\n",
    "    \"packageWeight\",\n",
    "    \"foodNutrients\"\n",
    ")\n",
    "\n",
    "# Clean and standardize\n",
    "df_silver = df_silver \\\n",
    "    .withColumn(\"description\", F.upper(F.trim(F.col(\"description\")))) \\\n",
    "    .withColumn(\"brandOwner\", F.upper(F.trim(F.col(\"brandOwner\")))) \\\n",
    "    .withColumn(\"brandName\", F.upper(F.trim(F.col(\"brandName\")))) \\\n",
    "    .withColumn(\"foodCategory\", F.upper(F.trim(F.col(\"foodCategory\")))) \\\n",
    "    .withColumn(\"marketCountry\", F.upper(F.trim(F.col(\"marketCountry\")))) \\\n",
    "    .withColumn(\"marketCountry\",\n",
    "        F.when(F.col(\"marketCountry\") == \"US\", \"UNITED STATES\")\n",
    "        .otherwise(F.col(\"marketCountry\"))\n",
    "    ) \\\n",
    "    .withColumn(\"servingSize\", F.col(\"servingSize\").cast(\"float\")) \\\n",
    "    .withColumn(\"has_ingredients\", F.col(\"ingredients\").isNotNull()) \\\n",
    "    .withColumn(\"ingested_at\", F.current_timestamp())\n",
    "\n",
    "# Drop duplicates\n",
    "df_silver = df_silver.dropDuplicates([\"fdcId\"])\n",
    "\n",
    "# Drop nulls on critical fields\n",
    "df_silver = df_silver.filter(\n",
    "    F.col(\"description\").isNotNull() &\n",
    "    F.col(\"brandOwner\").isNotNull()\n",
    ")\n",
    "\n",
    "# Write to Silver Delta table\n",
    "df_silver.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"silver_food_products\")\n",
    "\n",
    "print(f\"Silver table created with {df_silver.count()} records!\")\n",
    "\n",
    "# Verify\n",
    "spark.sql(\"SELECT COUNT(*) as total_records FROM silver_food_products\").show()\n",
    "spark.sql(\"\"\"\n",
    "    SELECT ingestion_category, COUNT(*) as count \n",
    "    FROM silver_food_products \n",
    "    GROUP BY ingestion_category \n",
    "    ORDER BY count DESC\n",
    "\"\"\").show()"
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
     "nuid": "6d0b1698-1f52-46e7-a466-774867643ab7",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "display(spark.table(\"silver_food_products\"))"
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
     "nuid": "3209ff41-9d3b-4755-ba1c-9e7902b2c948",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "display(spark.sql(\"\"\"\n",
    "    SELECT description, brandOwner, foodCategory, ingestion_category, ingredients\n",
    "    FROM silver_food_products\n",
    "    WHERE ingredients IS NOT NULL\n",
    "    LIMIT 20\n",
    "\"\"\"))"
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
   "notebookName": "02_silver_cleaning",
   "widgets": {}
  },
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 0
}