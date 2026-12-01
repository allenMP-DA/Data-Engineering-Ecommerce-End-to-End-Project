# E-Commerce Data Engineering & Analytics Project

An end-to-end data engineering and analytics project that transforms raw e-commerce data into structured, analytics-ready datasets and interactive Power BI dashboards.

The project demonstrates an automated ETL pipeline, object storage, data warehouse development, dimensional modeling, and business intelligence reporting.

---

## 1. Project Overview

This project focuses on building an end-to-end e-commerce data pipeline to extract, store, transform, and analyze data from an external API.

Using a modern data engineering workflow, raw data is ingested from the DummyJSON API, stored in object storage, processed through multiple data layers, and loaded into PostgreSQL for analytical querying.

The final datasets are connected to Power BI to create interactive dashboards that provide insights into e-commerce activity, customer distribution, product performance, and business trends.

### Project Objectives

- Develop an automated ETL pipeline using Apache Airflow.
- Extract e-commerce data from an external API.
- Implement a Bronze, Silver, and Gold data architecture.
- Store raw datasets using RustFS object storage.
- Transform and load structured datasets into PostgreSQL.
- Implement dimensional modeling using fact and dimension tables.
- Perform data validation and quality checks.
- Develop interactive Power BI dashboards for business analysis.

---

## 2. System Architecture

The project follows a layered data architecture that separates data ingestion, storage, transformation, and analytics.

### Data Pipeline Architecture

**Data Source → Extraction → Bronze → Silver → Gold → Power BI**


![E-Commerce Data Pipeline Architecture](./images/pipeline.png)

### Architecture Components

| Component | Description |
|---|---|
| DummyJSON API | Source of e-commerce data |
| Python | Data extraction and processing |
| Apache Airflow | ETL orchestration and scheduling |
| Docker | Containerization and service management |
| RustFS | Object storage for raw data |
| PostgreSQL | Relational database and data warehouse |
| Power BI | Data visualization and business intelligence |

---

## 3. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data extraction, processing, and transformation |
| Apache Airflow | Workflow orchestration |
| Docker | Containerization |
| RustFS | Object storage |
| PostgreSQL | Data warehouse |
| SQL | Data transformation and querying |
| Power BI | Dashboard development and visualization |
| DummyJSON API | E-commerce data source |

---

## 4. ETL Workflow

The pipeline follows the Extract, Transform, and Load (ETL) process.

### 4.1 Data Extraction

Data is extracted from the DummyJSON API using Python.

The project collects the following datasets:

- Products
- Customers (Users)
- Carts
- Product Reviews

Extracted datasets are stored in JSON format for downstream processing.

### 4.2 Bronze Layer – Raw Data

The Bronze layer stores the original extracted datasets in RustFS object storage.

**Purpose:**
- Preserve raw source data.
- Maintain an initial copy of extracted datasets.
- Support data traceability and reprocessing.

### 4.3 Silver Layer – Cleaned Data

The Silver layer processes raw datasets into structured and standardized formats.

Data preparation includes:

- Data type validation.
- Column standardization.
- Handling missing values.
- Duplicate checking.
- Data structure validation.

### 4.4 Gold Layer – Analytics-Ready Data

The Gold layer contains transformed datasets designed for analytical queries and business intelligence reporting.

The data is organized into fact and dimension tables using dimensional modeling.

These tables are loaded into PostgreSQL for reporting and analysis.

---

## 5. Database Design

The project uses PostgreSQL as its analytical database.

The database follows a dimensional modeling approach to support efficient analytical queries and Power BI reporting.

### Database Layers

| Layer | Description |
|---|---|
| Bronze | Raw extracted datasets |
| Silver | Cleaned and standardized datasets |
| Gold | Business-ready dimensional tables |

### Gold Layer Tables

| Table | Type | Description |
|---|---|---|
| `dim_product` | Dimension | Contains product information |
| `dim_customer` | Dimension | Contains customer information |
| `fact_cart_items` | Fact | Contains cart and product item details |
| `fact_product_reviews` | Fact | Contains product review information |

### Data Model

<!-- Insert your database ERD below -->

![E-Commerce Database ERD](./images/erd.png)

The Gold layer uses primary keys and foreign keys to establish relationships between fact and dimension tables.

---

## 6. Power BI Dashboard

Power BI is used to connect to the PostgreSQL data warehouse and transform analytical datasets into interactive business dashboards.

The dashboards provide a high-level overview of e-commerce activity and support deeper business analysis.

### 6.1 Executive Overview

<!-- Insert Executive Overview screenshot below -->

![Executive Overview](./images/overview.png)

Provides a summary of key business performance indicators and overall e-commerce activity.

### 6.2 Customer Analysis

<!-- Insert Customer Analysis screenshot below -->

![Customer Analysis](./images/customer.png)

Explores customer distribution by state and geographic location.

### 6.3 Product Analysis

<!-- Insert Product Analysis screenshot below -->

![Product Analysis](./images/product.png)

Examines product distribution, categories, brands, and product performance.

---

## 7. Key Business Insights

The analysis focuses on identifying patterns and trends across the available e-commerce datasets.

Key areas of investigation include:

- Product distribution across categories and brands.
- Customer distribution by state and geographic location.
- Cart activity and product purchasing patterns.
- Product review distribution and customer feedback.
- Relationships between products, customers, and cart activity.

*Specific findings and recommendations will be added based on the final Power BI analysis.*

---

## 8. Data Quality and Validation

Data quality checks are performed throughout the pipeline to improve data reliability.

Validation activities include:

- Checking for duplicate records.
- Identifying missing and null values.
- Validating data types.
- Verifying primary key uniqueness.
- Checking foreign key relationships.
- Comparing source and destination record counts.

These checks help ensure that the Gold layer contains consistent and reliable datasets for analytical reporting.

---

## 9. Project Structure

```text
ecommerce-project/
│
├── airflow/
│   ├── dags/
│   └── logs/
│
├── config/
│
├── data/
│
├── scripts/
│
├── sql/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── images/
│   ├── architecture.png
│   ├── database-erd.png
│   ├── executive-overview.png
│   ├── customer-analysis.png
│   └── product-analysis.png
│
├── docker-compose.yml
├── README.md
└── requirements.txt
```

*Note: Adjust the folder structure to match the actual organization of your GitHub repository.*

---

## 10. Project Challenges and Solutions

Some of the challenges encountered during development included:

### Data Quality Issues

Identifying missing values, duplicate records, and inconsistent data across source datasets.

### Database Relationships

Establishing appropriate primary and foreign key relationships between fact and dimension tables.

### ETL Orchestration

Coordinating data extraction, storage, transformation, and loading through Apache Airflow and Docker.

### Power BI Connectivity

Configuring PostgreSQL connectivity between the Docker environment and Power BI.

---

## 11. Future Improvements

Potential improvements for the project include:

- Implement incremental data loading.
- Add automated data quality monitoring.
- Implement pipeline failure notifications.
- Optimize SQL queries and database performance.
- Add more advanced customer and product analytics.
- Implement predictive analytics and forecasting.
- Deploy the pipeline to a cloud environment.

---

## 12. Data Source

**DummyJSON API**

[https://dummyjson.com/](https://dummyjson.com/)

The project uses publicly available sample e-commerce data for educational and portfolio purposes.

---

## 13. Author

**Allen Picazo**

Data Analyst | Data Engineering Enthusiast

- **GitHub:** [allenMP-DA](https://github.com/allenMP-DA)
- **Portfolio:** [Allen The Analyst](https://allenMP-DA.github.io/Portfolio/)

---

*This project was developed as a practical demonstration of end-to-end data engineering, database development, and business intelligence analytics.*