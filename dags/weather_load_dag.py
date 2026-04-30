import os
import json
import requests
import boto3
from datetime import datetime
from airflow.models.dag import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from botocore.config import Config

# Названия городов для загрузки
CITIES = ['Moscow', 'Dubai', 'Singapore']

def _get_api_key():
    """Достает API_KEY из существующего Airflow Connection 'openweather_api'"""
    try:
        # Ищем твой коннекшен, который ты протестировал в UI
        conn = BaseHook.get_connection('openweather_api')
        # Обычно API ключ лежит в поле Password или в Extra (json)
        return conn.password or conn.extra_dejson.get('api_key')
    except Exception as e:
        print(f"Ошибка при получении ключа из Connection: {e}")
        return os.getenv('WEATHER_API_KEY')

def _extract_and_upload(city):
    # 1. Получаем ключ
    api_key = _get_api_key()
    if not api_key:
        raise ValueError("Критическая ошибка: API_KEY не найден в коннекшене openweather_api!")

    # 2. Запрос к OpenWeather API
    url = "http://api.openweathermap.org/data/2.5/weather"
    params = {'q': city, 'appid': api_key, 'units': 'metric'}
    
    response = requests.get(url, params=params)
    if response.status_code != 200:
        raise Exception(f"API Error {response.status_code}: {response.text}")

    data = response.json()

    # 3. Настройка S3 (MinIO) через переменные из .env
    s3_url = os.getenv('S3_ENDPOINT_INTERNAL', 'http://minio:9005')
    s3_key = os.getenv('S3_KEY', 'admin')
    s3_secret = os.getenv('S3_SECRET', 'password')
    bucket_name = os.getenv('S3_BUCKET', 'weather-data')

    s3 = boto3.client(
        's3',
        endpoint_url=s3_url,
        aws_access_key_id=s3_key,
        aws_secret_access_key=s3_secret,
        region_name='us-east-1',
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'})
    )

    # 4. Формируем имя файла и грузим в MinIO
    now = datetime.now().strftime('%Y%m%d_%H%M%S')
    filename = f"bronze/{city}/weather_{now}.json"
    
    s3.put_object(Bucket=bucket_name, Key=filename, Body=json.dumps(data))
    print(f"✅ Город {city} успешно сохранен в MinIO: {filename}")

# Описание DAG
with DAG(
    dag_id='weather_load_final_v3', # Новая версия, чтобы не путаться
    start_date=datetime(2026, 4, 1),
    schedule='*/5 * * * *',
    catchup=False,
    tags=['weather', 'bronze', 'final']
) as dag:

    for city in CITIES:
        PythonOperator(
            task_id=f'load_{city.lower()}',
            python_callable=_extract_and_upload,
            op_kwargs={'city': city}
        )
