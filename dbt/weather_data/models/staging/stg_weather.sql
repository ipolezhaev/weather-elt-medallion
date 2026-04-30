{{
  config(
    materialized='view'
  )
}}

-- This model extracts key fields from the raw JSON stored in MinIO
with raw_data as (
    select
        _file as source_file,
        _file_body as json_content -- ClickHouse S3 engine treats the file body as _body
    from {{ source('minio_weather', 'raw_weather') }}
)

select
    JSONExtractString(json_content, 'name') as city,
    JSONExtractFloat(json_content, 'main', 'temp') as temperature,
    JSONExtractInt(json_content, 'main', 'humidity') as humidity,
    -- Вытаскиваем 'description' из ПЕРВОГО элемента массива 'weather'
    JSONExtractString(json_content, 'weather', 1, 'description') as weather_desc,
    -- Вытаскиваем 'main' (например, 'Clouds') из ПЕРВОГО элемента массива
    JSONExtractString(json_content, 'weather', 1, 'main') as weather_main,
    JSONExtractInt(json_content, 'dt') as observation_time_unix,
    fromUnixTimestamp(observation_time_unix) as observation_time,
    now() as ingested_at
from raw_data
