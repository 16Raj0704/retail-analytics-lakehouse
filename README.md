# Retail Analytics Lakehouse

An end-to-end data engineering project that transforms raw e-commerce data into a structured analytical lakehouse using Python, DuckDB, and Parquet, with a Power BI dashboard for business insights.

## Project Overview

This project implements a local Medallion Architecture (Bronze, Silver, Gold) using the Brazilian Olist E-Commerce dataset.

The pipeline processes approximately **1.64 million records across 9 CSV files**, performs data cleaning and validation, builds analytical fact and dimension tables, and delivers business insights through SQL and Power BI.

## Technology Stack

- **Language:** Python 3.11
- **Query Engine:** DuckDB
- **Storage Format:** Apache Parquet
- **Metadata Storage:** SQLite
- **Analytics:** SQL
- **Visualization:** Microsoft Power BI
- **Version Control:** Git and GitHub

## Architecture

```text
             Olist CSV Dataset
                     |
                     v
             BRONZE LAYER
       Raw data ingestion into Parquet
       File hashing and ingestion metadata
                     |
                     v
              SILVER LAYER
       Data cleaning and standardization
       Type casting and data validation
       Category translation enrichment
                     |
                     v
               GOLD LAYER
          Dimensional data modelling
          Fact and dimension tables
                     |
              +------+------+
              |             |
              v             v
          SQL Analytics   Power BI
                         Dashboard
```

## Dataset

The project uses the Brazilian Olist E-Commerce public dataset.

| Dataset | Records |
|---|---:|
| Customers | 99,441 |
| Geolocation | 1,000,163 |
| Orders | 99,441 |
| Order Items | 112,650 |
| Payments | 103,886 |
| Reviews | 99,224 |
| Products | 32,951 |
| Sellers | 3,095 |
| Category Translation | 71 |
| **Total** | **1,640,922** |

The raw dataset files are not included in this repository. Place the nine CSV files inside `data/raw/` before running the pipeline.

## Medallion Architecture Implementation

### 1. Bronze Layer

- Ingested all nine source CSV files into Parquet.
- Used DuckDB for efficient CSV processing.
- Implemented SHA-256 file hashing.
- Maintained ingestion metadata in SQLite.
- Implemented file-level idempotency to skip unchanged files.
- Used ZSTD compression.

**Validation:** 9/9 checks passed.

### 2. Silver Layer

Implemented transformations for customers, orders, transactions, products, reviews, sellers, geolocation, and category translations.

Key transformations:
- Standardized text fields and identifiers.
- Converted timestamps and numeric columns into appropriate data types.
- Preserved ZIP codes as strings.
- Investigated duplicate review IDs and geolocation records.
- Enriched category translations to resolve unmatched categories.
- Validated primary keys, null values, and data quality rules.

**Validation:** Silver data quality checks passed.

### 3. Gold Layer

Built a dimensional analytical model containing:

**Dimension tables**
- `dim_customers`
- `dim_products`
- `dim_sellers`
- `dim_date`

**Fact tables**
- `fact_order_items`
- `fact_payments`

Implemented a star schema with validated relationships and referential integrity.

**Validation results:**
- 37/37 Gold structural and data quality checks passed.
- 19/19 Gold business-rule checks passed.

## Business Analytics

Implemented 20 SQL business analysis queries covering:

- Revenue and monthly sales trends.
- Top-performing product categories.
- Seller revenue and performance.
- Average order value.
- Payment method distribution.
- Customer state-wise revenue.
- Order value segmentation.
- Repeat customer analysis.
- Customer lifetime revenue.
- Customer acquisition trends.
- Delivery performance and late deliveries.
- Review scores versus delivery performance.

### Selected Business Insights

| Metric | Result |
|---|---:|
| Product Revenue | R$13.59M |
| Freight Revenue | R$2.25M |
| Total Revenue Including Freight | R$15.84M |
| Total Orders in Item Fact | 98,666 |
| Total Items Sold | 112,650 |
| Average Order Value (Product Only) | R$137.75 |
| Eligible Delivered Orders | 96,470 |
| Late Delivered Orders | 6,534 |
| Late Delivery Rate | 6.77% |

The analysis also identified an association between late deliveries and lower customer review scores.

## Power BI Dashboard

Created an interactive Executive Overview dashboard featuring:

- Revenue KPI cards.
- Total orders and items sold.
- Average order value.
- Monthly revenue trend.
- Top 10 product categories by revenue.
- Revenue by customer state.
- Late delivery rate by state.
- Late versus on-time orders.
- Monthly late delivery trend.
- Year and customer state slicers.

The dashboard uses the Gold Parquet tables and a star-schema data model.

## Project Structure

```text
Data_Lakehouse/
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│       ├── dimensions/
│       └── facts/
│
├── src/
│   ├── ingestion/
│   ├── transformations/
│   │   └── gold/
│   └── quality/
│
├── sql/
│   └── gold/
│       └── business_analysis.sql
│
├── Retail_Analytics_Lakehouse_Dashboard.pbix
├── README.md
└── .gitignore
```

## How to Run

### 1. Clone the repository

```powershell
git clone https://github.com/16Raj0704/retail-analytics-lakehouse.git
cd retail-analytics-lakehouse
```

### 2. Create a virtual environment

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
pip install duckdb
```

### 4. Add the source dataset

Place the nine Olist CSV files in:

```text
data/raw/
```

### 5. Run the pipeline

Run the ingestion, Silver transformations, category enrichment, and Gold build scripts in their dependency order.

Example:

```powershell
python src/ingestion/bronze_ingestion.py
python src/quality/validate_bronze.py
```

Then run the Silver transformation scripts, enrichment script, and Silver validation:

```powershell
python src/transformations/silver_customers.py
python src/transformations/silver_orders.py
python src/transformations/silver_transactions.py
python src/transformations/silver_products.py
python src/transformations/silver_reviews.py
python src/transformations/silver_sellers.py
python src/transformations/silver_geolocation.py
python src/transformations/silver_category_translation.py
python src/transformations/enrich_category_translation.py
python src/quality/validate_silver.py
```

Build and validate Gold:

```powershell
python src/transformations/gold/build_dimensions.py
python src/transformations/gold/build_facts.py
python src/quality/validate_gold.py
python src/quality/validate_gold_business_rules.py
```

Run business analysis:

```powershell
python src/transformations/gold/run_business_analysis.py
```

## Future Enhancements

- Implement incremental record-level processing.
- Introduce surrogate keys and Slowly Changing Dimensions.
- Add automated pipeline scheduling.
- Integrate cloud storage and orchestration.
- Add automated testing and CI/CD.

## Author

**Raj Mohite**

GitHub: https://github.com/16Raj0704
