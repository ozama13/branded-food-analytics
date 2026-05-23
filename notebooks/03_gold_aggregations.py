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
     "nuid": "3f8d73bc-b5fa-4b74-a34a-ccc28b90e4cd",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "from pyspark.sql import functions as F\n",
    "from pyspark.sql.window import Window\n",
    "\n",
    "# Read from Silver\n",
    "df = spark.table(\"silver_food_products\")\n",
    "\n",
    "# ── Gold Table 1: Category Summary ──\n",
    "category_summary = df.groupBy(\"ingestion_category\").agg(\n",
    "    F.count(\"fdcId\").alias(\"total_products\"),\n",
    "    F.countDistinct(\"brandOwner\").alias(\"unique_brands\"),\n",
    "    F.sum(F.when(F.col(\"has_ingredients\"), 1).otherwise(0)).alias(\"products_with_ingredients\"),\n",
    "    F.round(\n",
    "        F.sum(F.when(F.col(\"has_ingredients\"), 1).otherwise(0)) / F.count(\"fdcId\") * 100, 2\n",
    "    ).alias(\"pct_with_ingredients\")\n",
    ")\n",
    "\n",
    "category_summary.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_category_summary\")\n",
    "\n",
    "print(\"Gold Table 1: Category Summary\")\n",
    "display(category_summary)\n",
    "\n",
    "# ── Gold Table 2: Top Brands per Category ──\n",
    "brand_counts = df.groupBy(\"ingestion_category\", \"brandOwner\").agg(\n",
    "    F.count(\"fdcId\").alias(\"product_count\")\n",
    ")\n",
    "\n",
    "window = Window.partitionBy(\"ingestion_category\").orderBy(F.desc(\"product_count\"))\n",
    "\n",
    "top_brands = brand_counts \\\n",
    "    .withColumn(\"rank\", F.rank().over(window)) \\\n",
    "    .filter(F.col(\"rank\") <= 10)\n",
    "\n",
    "top_brands.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_top_brands\")\n",
    "\n",
    "print(\"Gold Table 2: Top Brands per Category\")\n",
    "display(top_brands)\n",
    "\n",
    "# ── Gold Table 3: Market Coverage ──\n",
    "market_coverage = df.groupBy(\"marketCountry\").agg(\n",
    "    F.count(\"fdcId\").alias(\"total_products\"),\n",
    "    F.countDistinct(\"brandOwner\").alias(\"unique_brands\"),\n",
    "    F.countDistinct(\"ingestion_category\").alias(\"categories_covered\")\n",
    ")\n",
    "\n",
    "market_coverage.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_market_coverage\")\n",
    "\n",
    "print(\"Gold Table 3: Market Coverage\")\n",
    "display(market_coverage)\n",
    "\n",
    "# ── Gold Table 4: Brand Portfolio Size ──\n",
    "brand_portfolio = df.groupBy(\"brandOwner\").agg(\n",
    "    F.count(\"fdcId\").alias(\"total_products\"),\n",
    "    F.countDistinct(\"ingestion_category\").alias(\"categories_present\"),\n",
    "    F.countDistinct(\"marketCountry\").alias(\"markets_present\")\n",
    ").orderBy(F.desc(\"total_products\"))\n",
    "\n",
    "brand_portfolio.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_brand_portfolio\")\n",
    "\n",
    "print(\"Gold Table 4: Brand Portfolio\")\n",
    "display(brand_portfolio)\n",
    "\n",
    "print(\"\\nAll Gold tables created successfully!\")"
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
     "nuid": "10e13b30-99f5-4a9a-9adf-ab2c4e66cad2",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "from pyspark.sql import functions as F\n",
    "\n",
    "# Define additives to search for\n",
    "additives = {\n",
    "    \"High Fructose Corn Syrup\": \"HIGH FRUCTOSE CORN SYRUP\",\n",
    "    \"MSG\": \"MONOSODIUM GLUTAMATE\",\n",
    "    \"Red 40\": \"RED 40\",\n",
    "    \"Yellow 5\": \"YELLOW 5\",\n",
    "    \"Yellow 6\": \"YELLOW 6\",\n",
    "    \"Blue 1\": \"BLUE 1\",\n",
    "    \"Sodium Nitrite\": \"SODIUM NITRITE\",\n",
    "    \"Trans Fat\": \"PARTIALLY HYDROGENATED\",\n",
    "    \"Artificial Flavors\": \"ARTIFICIAL FLAVOR\",\n",
    "    \"Sodium Benzoate\": \"SODIUM BENZOATE\"\n",
    "}\n",
    "\n",
    "df = spark.table(\"silver_food_products\")\n",
    "\n",
    "# Add a column for each additive\n",
    "df_additives = df.filter(F.col(\"ingredients\").isNotNull())\n",
    "\n",
    "for additive_name, search_term in additives.items():\n",
    "    col_name = additive_name.lower().replace(\" \", \"_\")\n",
    "    df_additives = df_additives.withColumn(\n",
    "        col_name,\n",
    "        F.upper(F.col(\"ingredients\")).contains(search_term).cast(\"int\")\n",
    "    )\n",
    "\n",
    "# Write to Gold\n",
    "additive_cols = [k.lower().replace(\" \", \"_\") for k in additives.keys()]\n",
    "\n",
    "df_additives.select(\n",
    "    \"fdcId\", \"description\", \"brandOwner\", \n",
    "    \"foodCategory\", \"ingestion_category\", *additive_cols\n",
    ").write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_additive_flags\")\n",
    "\n",
    "print(\"Gold Table: Additive Flags created!\")\n",
    "display(spark.table(\"gold_additive_flags\").limit(10))"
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
     "nuid": "29382cb7-de89-4ac8-bda7-2010a582ce96",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "df_flags = spark.table(\"gold_additive_flags\")\n",
    "\n",
    "additive_cols = [\n",
    "    \"high_fructose_corn_syrup\", \"msg\", \"red_40\", \"yellow_5\",\n",
    "    \"yellow_6\", \"blue_1\", \"sodium_nitrite\", \"trans_fat\",\n",
    "    \"artificial_flavors\", \"sodium_benzoate\"\n",
    "]\n",
    "\n",
    "additive_by_category = df_flags.groupBy(\"ingestion_category\").agg(\n",
    "    F.count(\"fdcId\").alias(\"total_products\"),\n",
    "    *[F.round(F.sum(F.col(c)) / F.count(\"fdcId\") * 100, 2).alias(f\"pct_{c}\") \n",
    "      for c in additive_cols]\n",
    ")\n",
    "\n",
    "additive_by_category.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_additive_by_category\")\n",
    "\n",
    "print(\"Gold Table: Additive by Category created!\")\n",
    "display(additive_by_category)"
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
     "nuid": "4565f5de-b906-49ac-bf11-8ec261cce1d4",
     "showTitle": false,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "from pyspark.sql.functions import lit\n",
    "\n",
    "rows = []\n",
    "for col_name in additive_cols:\n",
    "    readable = col_name.replace(\"_\", \" \").title()\n",
    "    count = df_flags.filter(F.col(col_name) == 1).count()\n",
    "    total = df_flags.count()\n",
    "    pct = round(count / total * 100, 2)\n",
    "    rows.append((readable, count, total, pct))\n",
    "\n",
    "additive_summary = spark.createDataFrame(\n",
    "    rows, [\"additive\", \"products_containing\", \"total_products\", \"pct_of_all_products\"]\n",
    ").orderBy(F.desc(\"products_containing\"))\n",
    "\n",
    "additive_summary.write \\\n",
    "    .format(\"delta\") \\\n",
    "    .mode(\"overwrite\") \\\n",
    "    .option(\"overwriteSchema\", \"true\") \\\n",
    "    .saveAsTable(\"gold_additive_summary\")\n",
    "\n",
    "print(\"Gold Table: Additive Summary created!\")\n",
    "display(additive_summary)"
   ]
  }
 ],
 "metadata": {
  "application/vnd.databricks.v1+notebook": {
   "computePreferences": null,
   "dashboards": [
    {
     "elements": [],
     "globalVars": {},
     "guid": "",
     "layoutOption": {
      "grid": true,
      "stack": true
     },
     "nuid": "e64374e7-6e32-434d-bf54-cc213dfd8483",
     "origId": 8520172781774698,
     "title": "Retail Product Analytics Dashboard",
     "version": "DashboardViewV1",
     "width": 1024
    }
   ],
   "environmentMetadata": {
    "base_environment": "",
    "environment_version": "5"
   },
   "inputWidgetPreferences": null,
   "language": "python",
   "notebookMetadata": {
    "pythonIndentUnit": 4
   },
   "notebookName": "03_gold_aggregations",
   "widgets": {}
  },
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 0
}