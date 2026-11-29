# 🏦 Banking Fraud Analytics – End-to-End Data Engineering Pipeline

![AWS](https://img.shields.io/badge/AWS-Cloud-orange)
![Python](https://img.shields.io/badge/Python-3.x-blue)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE)
![Databricks](https://img.shields.io/badge/Databricks-Data%20Engineering-red)
![PySpark](https://img.shields.io/badge/PySpark-ETL-orange)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Storage-blue)

## 🚀 Project Overview

Banking Fraud Analytics is an end-to-end Data Engineering project that processes synthetic financial transaction data and generates fraud-related analytical insights.

The pipeline uses **Amazon S3, Amazon SQS, Apache Airflow, Databricks, PySpark, and Delta Lake** to automate data ingestion, transformation, and analytics.

When a CSV file is uploaded to Amazon S3, an event notification sends a message to SQS. Airflow polls the queue and triggers Databricks jobs to process the data through the Bronze, Silver, and Gold layers.

## 🏗️ Architecture

```text
       PaySim Transaction Dataset
                  |
                  ▼
              Amazon S3
               Raw Data
                  |
                  ▼
          S3 Event Notification
                  |
                  ▼
              Amazon SQS
                  |
                  ▼
            Apache Airflow
             Orchestration
                  |
                  ▼
          Databricks Bronze
                  |
                  ▼
          Databricks Silver
                  |
                  ▼
           Databricks Gold
                  |
                  ▼
              Delta Lake
                  |
                  ▼
           Fraud Analytics
```

## 📸 Project Screenshots

### Apache Airflow – Successful DAG Execution
![Airflow Successful DAG Run](screenshots/airflow_successful_dag_run.png)

### Amazon S3 – Data Lake Structure
![Amazon S3 Data Lake](screenshots/aws_s3_data_lake.png)

### Amazon SQS – Event Notification Configuration
![Amazon SQS Configuration](screenshots/aws_sqs_configuration.png)

### Databricks – Medallion Pipeline
![Databricks Medallion Pipeline](screenshots/databricks_medallion_pipeline.png)

## ☁️ Technologies Used

| Technology | Purpose |
|---|---|
| Amazon S3 | Cloud data lake |
| Amazon SQS | Event messaging |
| AWS IAM | Access management |
| S3 Event Notifications | Detect new file uploads |
| Apache Airflow | Workflow orchestration |
| Databricks | Data processing |
| PySpark | ETL transformations |
| Delta Lake | Data storage |
| Docker | Airflow environment |
| SQL | Fraud analytics |

## 🥉 Medallion Architecture

The project follows the Bronze–Silver–Gold architecture.

**Bronze Layer**
- Ingests raw PaySim transaction data.
- Stores data in Delta format.
- Tracks source file information.

**Silver Layer**
- Cleans and transforms transaction data.
- Performs data quality checks.
- Prepares structured data for analytics.

**Gold Layer**

Generates five analytical datasets:

1. Fraud Summary
2. Fraud by Transaction Type
3. Hourly Fraud Trends
4. High-Value Transactions
5. Top Fraud Accounts

## 🔄 Pipeline Workflow

1. Upload a transaction CSV file to Amazon S3.
2. S3 Event Notification sends an event to Amazon SQS.
3. Airflow polls SQS and validates the incoming event.
4. Airflow triggers the Databricks Bronze job.
5. Silver job cleans and transforms the data.
6. Gold job generates fraud analytics.
7. Airflow deletes the SQS message after successful processing.

An SQS Dead Letter Queue (DLQ) is configured to handle repeatedly failed messages.

## 📊 Dataset & Analytics

**Dataset:** PaySim Synthetic Mobile Money Transactions

| Metric | Value |
|---|---:|
| Total Transactions | 6,362,620 |
| Fraudulent Transactions | 8,213 |
| Fraud Percentage | 0.129% |

**Analytics generated:**
- Overall fraud summary
- Fraud distribution by transaction type
- Hourly fraud trends
- High-value transactions
- Top fraud accounts

*Note: PaySim is a synthetic dataset. This project implements rule-based fraud analytics and SQL aggregations, not a trained machine learning model.*

## 🎯 Key Features

- Event-driven data ingestion using S3 and SQS.
- Automated pipeline orchestration using Airflow.
- Databricks job execution through REST API.
- Bronze, Silver, and Gold data architecture.
- Distributed processing using PySpark.
- Delta Lake storage.
- SQS Dead Letter Queue configuration.
- Message deletion after successful processing.

## 📁 Project Structure

```text
banking-fraud-analytics/
│
├── dags/
│   └── banking-fraud/
│       └── banking_fraud_dag.py
│
├── screenshots/
│   ├── airflow_successful_dag_run.png
│   ├── aws_s3_data_lake.png
│   ├── aws_sqs_configuration.png
│   └── databricks_medallion_pipeline.png
│
├── .env.example
├── .gitignore
├── docker-compose.yaml
└── README.md
```

*Note: Databricks notebooks and SQL analytics are maintained in the Databricks workspace and are not included in this repository.*

## ⚙️ Setup Instructions

**Prerequisites:** Python, Docker Desktop, Git, AWS account, and Databricks workspace.

**1. Clone the repository**

```bash
git clone https://github.com/chaitanyagurav59-byte/banking-fraud-analytics.git

cd banking-fraud-analytics
```

**2. Create your environment file**

```powershell
Copy-Item .env.example .env
```

Configure your Databricks credentials, job IDs, AWS region, SQS queue URL, and S3 bucket details in `.env`.

**3. Configure the AWS connection in Airflow**

Create an Airflow connection with:

- Connection ID: `aws_default`
- Connection Type: Amazon Web Services
- AWS credentials and region: `ap-south-1`

**4. Start Airflow**

```bash
docker compose up airflow-init
docker compose up -d
```

Access Airflow at `http://localhost:8080`.

Upload a CSV file to the configured S3 input prefix to trigger the pipeline.

**Security:** Never commit `.env` files, AWS credentials, or Databricks tokens to GitHub.

## 📚 Skills Demonstrated

- Python and PySpark
- SQL and ETL development
- Amazon S3 and Amazon SQS
- AWS IAM and Event Notifications
- Apache Airflow
- Databricks and Delta Lake
- Medallion Architecture
- Docker and Git

## 📊 Project Outcome

Successfully built and tested an event-driven Data Engineering pipeline.

The end-to-end test confirmed that an S3 file upload triggered Airflow, all five DAG tasks completed successfully, Databricks processed the data through Bronze, Silver, and Gold, and the SQS message was deleted after successful completion.

## 🚀 Future Improvements

- Machine learning-based fraud detection.
- Automated data quality monitoring.
- CI/CD using GitHub Actions.
- Improved pipeline monitoring and alerting.

## 👨‍💻 Author

**Chaitanya Gurav**

- GitHub: [chaitanyagurav59-byte](https://github.com/chaitanyagurav59-byte)
- Project: [Banking Fraud Analytics](https://github.com/chaitanyagurav59-byte/banking-fraud-analytics)

---

**Banking Fraud Analytics – Turning Transaction Data into Fraud Insights! 🏦**
