# Retail Product Analytics Platform — AWS + Databricks

An end-to-end data lakehouse pipeline that ingests real branded food product data from the USDA FoodData Central API, transforms it through the Medallion Architecture on Databricks, and delivers a business-ready analytics dashboard revealing additive prevalence trends across food categories.

![Architecture Diagram](images/architecture.png)

---

## Table of Contents
- [Business Problem](#business-problem)
- [Architecture Overview](#architecture-overview)
- [Tech Stack](#tech-stack)
- [Features](#features)
- [Medallion Architecture](#medallion-architecture)
- [Key Findings](#key-findings)
- [Project Structure](#project-structure)
- [Setup & Deployment](#setup--deployment)
- [Dashboard](#dashboard)
- [Data Model](#data-model)
- [Lessons Learned](#lessons-learned)
- [Author](#author)

---

## Business Problem

Retail buyers and category managers need visibility into the ingredient and additive landscape of their product portfolio to make informed sourcing decisions, respond to consumer health trends, and benchmark brands across categories.

This pipeline ingests 495 real branded food products across 5 categories from the USDA FoodData Central API, transforms the data through a Medallion Architecture, and surfaces actionable insights about additive prevalence — answering questions like:

- Which food categories contain the most artificial additives?
- How prevalent is High Fructose Corn Syrup across beverages?
- Which categories are cleanest for health-conscious consumers?
- Which brands have the largest product portfolios?

---

## Architecture Overview

```
USDA FoodData Central API
          ↓
    AWS Lambda            ← fetches 100 products per category
          ↓
      AWS S3              ← raw JSON landing zone
                            partitioned by category/date
          ↓
  Databricks Bronze       ← ingest raw S3 data into Delta table
          ↓
  Databricks Silver       ← clean, deduplicate, standardize
          ↓
   Databricks Gold        ← business-ready aggregations +
                            additive detection engine
          ↓
 Databricks SQL Dashboard ← retail analytics visualizations
```

---

## Tech Stack

| Service | Purpose |
|---|---|
| USDA FoodData Central API | Real branded food product data source |
| AWS Lambda (Python 3.12) | API ingestion and S3 landing |
| AWS S3 | Raw JSON data lake storage |
| AWS CloudFormation | Infrastructure as Code |
| Databricks | Medallion Architecture compute platform |
| Delta Lake | ACID-compliant table format |
| PySpark | Large-scale data transformation |
| Databricks SQL Dashboard | Business analytics visualizations |

---

## Features

- **Real API ingestion** — live branded food data fetched from USDA FoodData Central across 5 categories
- **Medallion Architecture** — Bronze → Silver → Gold transformation layers following industry standard patterns
- **Additive detection engine** — flags 10 harmful additives per product including MSG, Red 40, High Fructose Corn Syrup, Trans Fat, and more
- **Category benchmarking** — ranks food categories by average additive score
- **Brand analytics** — identifies top brands by product portfolio size
- **Delta Lake** — ACID transactions and schema enforcement on all tables
- **Infrastructure as Code** — AWS infrastructure deployable via CloudFormation

---

## Medallion Architecture

### Bronze Layer — Raw Ingestion
- Reads raw JSON files from S3 using boto3
- Drops null-type columns incompatible with Delta Lake
- Writes to Delta table: `bronze_food_products`
- **500 raw records** across 5 categories

### Silver Layer — Cleaned & Standardized
- Deduplicates on `fdcId`
- Standardizes text fields to uppercase
- Normalizes country values (`US` → `UNITED STATES`)
- Casts `servingSize` to float
- Adds `has_ingredients` boolean flag
- Drops records missing critical fields
- Writes to Delta table: `silver_food_products`
- **495 clean records** after deduplication

### Gold Layer — Business Ready
Four aggregation tables:

| Table | Description |
|---|---|
| `gold_category_summary` | Product counts and ingredient coverage per category |
| `gold_top_brands` | Top 10 brands by product count per category |
| `gold_additive_flags` | Per-product binary flags for 10 harmful additives |
| `gold_additive_by_category` | Additive prevalence percentages per category |
| `gold_additive_summary` | Overall additive prevalence across all 495 products |
| `gold_brand_portfolio` | Brand portfolio size and market reach |

---

## Key Findings

| Finding | Insight |
|---|---|
| **Artificial Flavors** are in 18.18% of all products | Most prevalent additive across all categories |
| **Cereals** scored highest on the additive scale (9.67) | Most processed category despite being marketed as healthy |
| **Baby Foods** scored nearly 0 on the additive scale | Cleanest category by far |
| **Red 40** found in 16% of cereals | Artificial dye heavily used in breakfast foods |
| **Beverages** have the highest High Fructose Corn Syrup rate (14%) | Common sweetener in drinks |
| **Dairy** has the highest Artificial Flavors rate (33.68%) | Heavily flavored category |

![Additive Prevalence](images/additive_prevalence.png)
![Additive Score by Category](images/additive_score.png)
![Additive by Category](images/additive_by_category.png)

---

## Project Structure

```
retail-product-analytics/
├── infrastructure/
│   └── template.yaml            ← CloudFormation IaC (Lambda + S3)
├── ingestion/
│   └── lambda_function.py       ← fetches USDA API, lands JSON in S3
├── notebooks/
│   ├── 01_bronze_ingestion.py   ← raw S3 → Delta bronze table
│   ├── 02_silver_cleaning.py    ← clean, deduplicate, standardize
│   └── 03_gold_aggregations.py  ← business aggregations + additive detection
├── images/
│   ├── architecture.png
│   ├── dashboard_overview.png
│   ├── additive_prevalence.png
│   ├── additive_by_category.png
│   ├── additive_score.png
│   ├── top_brands.png
│   └── products_by_category.png
└── README.md
```

---

## Setup & Deployment

### Prerequisites
- AWS account (free tier eligible)
- Databricks account (Community Edition or higher)
- USDA FoodData Central API key (free at fdc.nal.usda.gov)

### 1. Deploy AWS Infrastructure

```bash
aws cloudformation deploy \
  --template-file infrastructure/template.yaml \
  --stack-name retail-analytics \
  --parameter-overrides \
      AccountId=YOUR_ACCOUNT_ID \
  --capabilities CAPABILITY_NAMED_IAM
```

### 2. Configure the Lambda

Replace the following in `ingestion/lambda_function.py`:
- `YOUR_ACCOUNT_ID` — your AWS account ID
- `YOUR_USDA_API_KEY` — your USDA FoodData Central API key

### 3. Run the Databricks Notebooks

Run notebooks in order:
1. `01_bronze_ingestion.py`
2. `02_silver_cleaning.py`
3. `03_gold_aggregations.py`

> **Note:** Configure your AWS credentials via `boto3` in the bronze notebook. IAM policies use full-access managed policies for simplicity. In production these would be scoped to least-privilege permissions.

---

## Dashboard

The Databricks SQL Dashboard provides 5 visualizations for retail category managers:

![Dashboard Overview](images/dashboard_overview.png)

**Total Products by Category**
![Products by Category](images/products_by_category.png)

**Top 10 Brands by Product Count**
![Top Brands](images/top_brands.png)

**Most Common Additives Across All Products**
![Additive Prevalence](images/additive_prevalence.png)

**Average Additive Score by Category**
![Additive Score](images/additive_score.png)

**Additive Prevalence by Food Category**
![Additive by Category](images/additive_by_category.png)

---

## Data Model

### Silver Table: `silver_food_products`

| Attribute | Type | Description |
|---|---|---|
| `fdcId` | String (PK) | Unique USDA food ID |
| `description` | String | Product name |
| `brandOwner` | String | Brand owner name |
| `brandName` | String | Brand name |
| `foodCategory` | String | USDA food category |
| `ingestion_category` | String | Pipeline ingestion category |
| `ingredients` | String | Full ingredients list |
| `has_ingredients` | Boolean | Whether ingredients are available |
| `marketCountry` | String | Country of sale |
| `servingSize` | Float | Serving size amount |
| `servingSizeUnit` | String | Serving size unit |
| `ingested_at` | Timestamp | Pipeline ingestion timestamp |

### Gold Table: `gold_additive_flags`

| Attribute | Type | Description |
|---|---|---|
| `fdcId` | String | Unique USDA food ID |
| `high_fructose_corn_syrup` | Integer | 1 if detected, 0 if not |
| `msg` | Integer | 1 if detected, 0 if not |
| `red_40` | Integer | 1 if detected, 0 if not |
| `yellow_5` | Integer | 1 if detected, 0 if not |
| `yellow_6` | Integer | 1 if detected, 0 if not |
| `blue_1` | Integer | 1 if detected, 0 if not |
| `sodium_nitrite` | Integer | 1 if detected, 0 if not |
| `trans_fat` | Integer | 1 if detected, 0 if not |
| `artificial_flavors` | Integer | 1 if detected, 0 if not |
| `sodium_benzoate` | Integer | 1 if detected, 0 if not |

---

## Lessons Learned

- **Databricks Community Edition restricts JVM and Hadoop configuration access** — S3 credentials must be passed via boto3 directly rather than Hadoop or Spark configuration methods
- **Delta Lake does not support NullType in complex types** — columns containing nested null arrays must be dropped before writing to Delta
- **Schema mismatches on Delta tables require `overwriteSchema` option** — without it Delta rejects writes that don't match the existing table schema
- **Country values require normalization** — the same country appeared as both `US` and `UNITED STATES` requiring explicit mapping in the Silver layer
- **Ingredient parsing on raw strings is powerful** — simple string matching on ingredient lists can surface meaningful health insights without NLP
- **Medallion Architecture separates concerns cleanly** — keeping Bronze raw, Silver clean, and Gold aggregated made debugging significantly easier

---

## Author

**Olivia Zama**
AWS Solutions Architect Associate | AWS Data Engineer Associate | PMP

[GitHub](https://github.com/ozama13) · [LinkedIn](https://www.linkedin.com/in/olivia-zama-374417197/)
