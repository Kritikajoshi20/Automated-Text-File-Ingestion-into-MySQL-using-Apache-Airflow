**Automated Text File Ingestion using Apache Airflow**

This project implements an automated ETL pipeline using Apache Airflow, Google Drive, and MySQL.
Text files uploaded to a Google Drive folder are automatically detected, processed, cleaned, and loaded into a MySQL database.

**Tech Stack**

1. Apache Airflow
2. Python
3. Google Drive API (Service Account)
4. MySQL
5. Docker & Docker Compose

**Key Features**

1. Ingests multiple .txt files from a Google Drive folder
2. No hardcoded file IDs (folder-based detection)
3. Data cleaning, validation, and duplicate handling
4. Metadata tracking using source_file
5. Fully containerized and reproducible

**How It Works**

1. Upload text files to Google Drive
2. Airflow detects and downloads all files
3. Data is cleaned and deduplicated
4. Clean records are loaded into MySQL

🚀 **How to Run**

1. Clone the repository
2. Add your Google Drive service account key (locally, not committed)
3. Update environment variables if required
4. Run:
        docker compose up -d
5. Access Airflow UI and trigger the DAG
