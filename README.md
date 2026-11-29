\# Banking Fraud Analytics Platform



An end-to-end data engineering project that processes synthetic banking transactions using \*\*AWS, Databricks, PySpark, Delta Lake, and Apache Airflow\*\*. The platform uses an event-driven architecture to ingest transaction files from Amazon S3, process them through a Medallion architecture, and generate fraud analytics.



\## Project Overview



This project demonstrates how a data engineering pipeline can process large-scale financial transaction data and generate insights to support fraud monitoring.



When a CSV file is uploaded to Amazon S3, an S3 event notification sends a message to Amazon SQS. Apache Airflow polls the queue and orchestrates the Databricks jobs to process the data through Bronze, Silver, and Gold layers.



\## Architecture



```mermaid

flowchart TD

&#x20;   A\["PaySim Transaction Dataset"] --> B\["Amazon S3 - Raw"]

&#x20;   B --> C\["S3 Event Notification"]

&#x20;   C --> D\["Amazon SQS"]

&#x20;   D --> E\["Apache Airflow"]

&#x20;   E --> F\["Databricks - Bronze"]

&#x20;   F --> G\["Databricks - Silver"]

&#x20;   G --> H\["Databricks - Gold"]

&#x20;   H --> I\["Delta Lake Tables"]

&#x20;   I --> J\["Fraud Analytics and Dashboard"]

```



\## Technology Stack



| Category | Technologies |

|---|---|

| Cloud | AWS |

| Storage | Amazon S3 |

| Messaging | Amazon SQS |

| Data Processing | Databricks, PySpark |

| Data Lake | Delta Lake |

| Architecture | Medallion Architecture |

| Orchestration | Apache Airflow |

| Containerization | Docker, Docker Compose |

| Analytics | Databricks SQL |



\## Dataset



The project uses the \*\*PaySim Synthetic Financial Dataset\*\*, which simulates mobile money transactions.



\- Total transactions: 6,362,620

\- Fraudulent transactions: 8,213

\- Transaction types: CASH-IN, CASH-OUT, DEBIT, PAYMENT, TRANSFER



The dataset is synthetic and does not contain actual customer banking transactions.



\## Data Engineering Workflow



\### 1. Data Ingestion



\- Upload transaction CSV files to Amazon S3.

\- Store incoming files in the Raw layer.

\- Configure S3 Event Notifications to detect new CSV uploads.

\- Send event messages to Amazon SQS.



\### 2. Workflow Orchestration



Apache Airflow monitors the SQS queue and triggers the processing pipeline.



The DAG:

\- Receives and validates S3 event messages.

\- Extracts the uploaded file location.

\- Triggers Databricks jobs.

\- Waits for each processing stage to complete.

\- Deletes the SQS message only after successful processing.



\### 3. Medallion Architecture



\*\*Bronze Layer\*\*

\- Reads raw CSV transaction data.

\- Stores ingested data in Delta format.



\*\*Silver Layer\*\*

\- Cleans and transforms transaction data.

\- Applies data quality checks.

\- Prepares data for analytics.



\*\*Gold Layer\*\*

\- Generates aggregated fraud analytics.

\- Creates business-level analytical tables.



\### 4. Fraud Analytics



The Gold layer contains analytical tables for:



\- Overall fraud summary

\- Fraud by transaction type

\- Hourly fraud trends

\- High-value transactions

\- Top fraud accounts



The project uses rule-based analytics and aggregations. It does not currently implement a trained machine learning model.



\## Screenshots



\### AWS S3 Data Lake



!\[AWS S3 Data Lake](screenshots/aws\_s3\_data\_lake.png)



\### AWS SQS Configuration



!\[AWS SQS Configuration](screenshots/aws\_sqs\_configuration.png)



\### Databricks Medallion Pipeline



!\[Databricks Medallion Pipeline](screenshots/databricks\_medallion\_pipeline.png)



\### Airflow Successful DAG Run



!\[Airflow Successful DAG Run](screenshots/airflow\_successful\_dag\_run.png)



\## Project Structure



```text

banking-fraud-analytics-data/

│

├── dags/

│   └── banking-fraud/

│       └── banking\_fraud\_dag.py

│

├── screenshots/

│   ├── airflow\_successful\_dag\_run.png

│   ├── aws\_s3\_data\_lake.png

│   ├── aws\_sqs\_configuration.png

│   └── databricks\_medallion\_pipeline.png

│

├── .env.example

├── .gitignore

├── docker-compose.yaml

└── README.md

```



Databricks notebooks and SQL analytics are maintained in the Databricks workspace and are not currently included in this repository.



\## Setup and Configuration



\### Prerequisites



\- Docker Desktop

\- Docker Compose

\- AWS account

\- Databricks workspace

\- Amazon S3 bucket

\- Amazon SQS queue



\### 1. Clone the Repository



```bash

git clone YOUR\_GITHUB\_REPOSITORY\_URL

cd banking-fraud-analytics-data

```



\### 2. Configure Environment Variables



Create your local `.env` file using the example:



```powershell

Copy-Item .env.example .env

```



Update `.env` with your own values:



\- Databricks workspace URL and access token

\- Bronze, Silver, and Gold Databricks Job IDs

\- AWS region

\- SQS queue URL

\- S3 bucket name

\- S3 input prefix



Never commit your actual `.env` file or credentials to GitHub.



\### 3. Configure AWS Connection in Airflow



Create an Airflow connection with:



\- Connection ID: `aws\_default`

\- Connection Type: Amazon Web Services

\- AWS credentials: your own IAM access key and secret key

\- Region: your AWS region



Ensure the IAM user has the required permissions to receive, inspect, delete, and manage visibility of messages in the configured SQS queues.



\### 4. Start Airflow



Initialize the Airflow environment:



```bash

docker compose up airflow-init

```



Start the services:



```bash

docker compose up -d

```



Access the Airflow UI at:



```text

http://localhost:8080

```



Make sure your Databricks jobs, AWS resources, and Airflow connection are configured before triggering the pipeline.



\## Key Features



\- Event-driven data ingestion using S3 Event Notifications.

\- SQS-based event messaging.

\- Automated workflow orchestration with Apache Airflow.

\- Distributed data processing using Databricks and PySpark.

\- Bronze, Silver, and Gold data layers.

\- Delta Lake storage.

\- Rule-based fraud analytics.

\- SQS message deletion after successful pipeline execution.

\- Docker-based Airflow environment.



\## Future Improvements



\- Add machine learning-based fraud detection.

\- Implement data quality monitoring and alerting.

\- Improve pipeline observability and failure recovery.

\- Add automated testing and CI/CD.

\- Extend analytics with additional fraud detection rules.



\## Project Outcome



Successfully implemented and tested an end-to-end event-driven pipeline:



\*\*Amazon S3 → SQS → Apache Airflow → Databricks → Delta Lake → Gold Analytics\*\*



The end-to-end test confirmed that an uploaded CSV file triggered the Airflow workflow, completed Bronze, Silver, and Gold processing, and resulted in successful SQS message deletion.



\## Author



\*\*Chaitanya Gurav\*\*



GitHub: \[chaitanyagurav59-byte](https://github.com/chaitanyagurav59-byte)



\---



\*This project was developed as a hands-on demonstration of cloud data engineering, distributed processing, workflow orchestration, and analytical data pipelines.\*

