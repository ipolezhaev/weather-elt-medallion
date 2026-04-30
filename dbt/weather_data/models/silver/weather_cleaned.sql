{{
  config(
    materialized='table',
    engine='ReplacingMergeTree()',
    order_by='(city, observation_time)',
    settings={
        'storage_policy': 'weather_tiered_policy'
    },
    ttl="observation_time + INTERVAL 7 DAY TO DISK 'minio_disk'"
  )
}}


SELECT
    city,
    observation_time,
    round(avg(temperature), 1) as temp,
    max(humidity) as humidity,
    max(weather_desc) as weather_desc,
    max(weather_main) as weather_main,
    max(ingested_at) as ingested_at
FROM {{ ref('stg_weather') }}
GROUP BY 
    city, 
    observation_time

