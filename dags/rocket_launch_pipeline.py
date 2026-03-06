from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json
import os

API_URL = "https://ll.thespacedevs.com/2.0.0/launch/upcoming"

BASE_PATH = "/opt/airflow/output"


def fetch_launch_data():
    response = requests.get(API_URL)
    data = response.json()

    os.makedirs(f"{BASE_PATH}/json", exist_ok=True)

    with open(f"{BASE_PATH}/json/launches.json", "w") as f:
        json.dump(data, f, indent=4)


def download_images():
    with open(f"{BASE_PATH}/json/launches.json") as f:
        data = json.load(f)

    launches = data["results"]

    os.makedirs(f"{BASE_PATH}/images", exist_ok=True)

    for launch in launches:
        image_url = launch.get("image")
        name = launch.get("name", "rocket")

        if image_url:
            filename = name.replace(" ", "_").replace("|", "") + ".jpg"
            filepath = f"{BASE_PATH}/images/{filename}"

            try:
                img = requests.get(image_url).content
                with open(filepath, "wb") as handler:
                    handler.write(img)
            except Exception as e:
                print("Image download failed:", e)


default_args = {
    "owner": "airflow",
}

with DAG(
    dag_id="rocket_launch_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 6 * * 1,3,5",   # Mon Wed Fri 06:00
    catchup=False,
    default_args=default_args,
) as dag:

    fetch_data = PythonOperator(
        task_id="fetch_launch_data",
        python_callable=fetch_launch_data,
    )

    download_images_task = PythonOperator(
        task_id="download_images",
        python_callable=download_images,
    )

    fetch_data >> download_images_task