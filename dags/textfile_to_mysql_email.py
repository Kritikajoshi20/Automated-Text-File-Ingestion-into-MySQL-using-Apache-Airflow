#Import necessary libraries
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
import io
import os
import smtplib
from email.mime.text import MIMEText

#CONFIGURATION
FOLDER_ID = "1Xyf0upcv1hMs7TF6_BQ8WM1qachpWORa"
GCP_KEY_PATH = "/opt/airflow/data/gcp-key.json"
LOCAL_DIR = "/opt/airflow/data/gdrive_files"

SENDER_EMAIL = "jkritika2060@gmail.com"
APP_PASSWORD = "tmoopowtkfwwbyqg"

#Task 1: Download all TXT files from google drive folder
def download_all_txt_files():
    os.makedirs(LOCAL_DIR, exist_ok=True)

    creds = service_account.Credentials.from_service_account_file(
        GCP_KEY_PATH,
        scopes=["https://www.googleapis.com/auth/drive.readonly"]
    )

    service = build("drive", "v3", credentials=creds)

    results = service.files().list(
        q=f"'{FOLDER_ID}' in parents and mimeType='text/plain'",
        fields="files(id, name)"
    ).execute()

    files = results.get("files", [])
    if not files:
        raise Exception("No .txt files found in Google Drive folder")

    for file in files:
        file_id = file["id"]
        file_name = file["name"]
        local_path = os.path.join(LOCAL_DIR, file_name)

        request = service.files().get_media(fileId=file_id)
        with io.FileIO(local_path, "wb") as fh:
            downloader = MediaIoBaseDownload(fh, request)
            done = False
            while not done:
                _, done = downloader.next_chunk()

#Task 2: Load all files into MySQL
def load_all_files_to_mysql():
    mysql_hook = MySqlHook(mysql_conn_id="mysql_local")
    conn = mysql_hook.get_conn()
    cursor = conn.cursor()

    #Correct table schema 
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR(100),
            age INT,
            source_file VARCHAR(255)
        )
    """)

    for filename in os.listdir(LOCAL_DIR):
        if filename.endswith(".txt"):
            file_path = os.path.join(LOCAL_DIR, filename)

            with open(file_path, "r") as file:
                for line in file:
                    parts = line.strip().split(",")

                    if len(parts) == 2:
                        name, age = parts
                    elif len(parts) == 3:
                        _, name, age = parts
                    else:
                        continue

                    cursor.execute(
                        """
                        INSERT IGNORE INTO users (name, age, source_file)
                        VALUES (%s, %s, %s)
                        """,
                        (name, int(age), filename)
                    )


    conn.commit()
    cursor.close()
    conn.close()

#Task 3: Send email notification
def send_real_email():
    msg = MIMEText("Airflow Job Complete – All Google Drive TXT files loaded into MySQL")
    msg["Subject"] = "Airflow Job Complete"
    msg["From"] = SENDER_EMAIL
    msg["To"] = SENDER_EMAIL

    server = smtplib.SMTP_SSL("smtp.gmail.com", 465)
    server.login(SENDER_EMAIL, APP_PASSWORD)
    server.send_message(msg)
    server.quit()

#DAG Definition
with DAG(
    dag_id="gdrive_folder_txt_to_mysql_and_email",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    download_task = PythonOperator(
        task_id="download_all_txt_files",
        python_callable=download_all_txt_files
    )

    load_task = PythonOperator(
        task_id="load_all_files_into_mysql",
        python_callable=load_all_files_to_mysql
    )

    email_task = PythonOperator(
        task_id="send_completion_email",
        python_callable=send_real_email
    )

    download_task >> load_task >> email_task
