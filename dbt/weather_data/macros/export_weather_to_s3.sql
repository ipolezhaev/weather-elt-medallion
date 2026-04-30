{% macro export_weather_to_s3(target_date) %}
    
    {% set s3_path = "http://minio:9005/weather/archive/weather_" ~ target_date ~ ".csv" %}
    
    {{ log("🚀 Exporting CLEAN snapshot for " ~ target_date, info=True) }}

    {% set query %}
        INSERT INTO FUNCTION 
           s3('{{ s3_path }}', 
              '{{ env_var("MINIO_ROOT_USER") }}', 
              '{{ env_var("MINIO_ROOT_PASSWORD") }}', 
              'CSVWithNames')
        SETTINGS 
            s3_truncate_on_insert = 1,        -- Allows overwriting the file
            s3_create_new_file_on_insert = 1, -- Allows creating a fresh file
            connect_timeout = 20
        SELECT 
            city,
            observation_time,
            temp,
            humidity,
            weather_desc,
            weather_main,
            ingested_at
        FROM {{ ref('weather_cleaned') }} FINAL
        WHERE toDate(observation_time) = '{{ target_date }}'
    {% endset %}

    {% do run_query(query) %}
    
    {{ log("✅ Success! File overwritten: " ~ s3_path, info=True) }}

{% endmacro %}


