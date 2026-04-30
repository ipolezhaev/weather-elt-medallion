# 🌦️ Weather ELT Project: Medallion Architecture & Tiered Storage

### 🎯 1. The Mission
Building a modern end-to-end ELT process using the **Medallion Architecture (Bronze → Silver → Gold)**. The project automates regular incremental ingestion of weather data via the OpenWeather API.

**Key Highlights:**
*   **Transparent Lineage:** Powered by the Cosmos library, each dbt model is visualized as an individual task within the Airflow UI.
*   **Tiered Storage:** Automated "cold data" offloading from ClickHouse to MinIO (S3) based on defined TTL policies.
*   **Security First:** Complete secret isolation. The codebase is free of hardcoded credentials; all keys are managed via `.env` files and Airflow Connections.

---

### 🛠 2. The Stack
*   **Orchestration:** [Astro CLI](https://astronomer.io) (Airflow + Cosmos for dbt integration).
*   **Storage:** [ClickHouse](https://clickhouse.com) (OLAP Database) with S3 disk support.
*   **Transformation:** [dbt](https://getdbt.com) (using the `dbt-clickhouse` adapter).
*   **S3 / Bronze Layer:** [MinIO](https://min.io) (S3-compatible object storage for cold storage).
*   **Tools:** VS Code, Docker, Git.

---

### 🧱 3. Data Architecture (Medallion)
1.  **Bronze (Raw):** Airflow extractor fetches raw JSON from the API and loads it into ClickHouse "as-is".
2.  **Silver (Staging/Cleansing):** dbt performs data cleansing, type casting, unit conversion (Kelvin → Celsius), and deduplication. Data Quality tests are executed at this stage.
3.  **Gold (Marts):** Final analytical marts providing daily aggregates, city-level metrics, and weather trends.

---

### 📋 4. Prerequisites
The project runs in Docker containers. Before starting, ensure you have the following installed:
1.  **Docker Desktop** — must be running.
2.  **Astro CLI** — the core management tool for Airflow.
    *   Mac: `brew install astro`
    *   Windows/Linux: [Installation Guide](https://astronomer.io).

---

### 🔐 5. Secrets & Ports Setup
Before launching, create a **`.env`** file in the project root:
```bash
CH_USER=admin
CH_PASS=password
S3_KEY=admin
S3_SECRET=password
S3_BUCKET=weather-data
WEATHER_API_KEY=your_api_key_here
ASTRONOMER_WEBSERVER_PORT=8081
```
*In the Airflow UI, configure the Connection `openweather_api` (Type: HTTP, Password: your_api_key).*

#### 🌐 Port Map


| Service | Port | Description |
| :--- | :--- | :--- |
| **Airflow UI** | `8081` | Pipeline orchestration (Login: admin/admin) |
| **ClickHouse HTTP** | `8123` | Interface for dbt and Play UI |
| **ClickHouse TCP** | `9000` | Native connection (DBeaver/Cosmos) |
| **MinIO Console** | `9001` | Web-based bucket explorer |
| **MinIO API** | `9005` | API for S3 disk and Python extractor |

---

### 🚀 6. Launch & Operations

#### Getting Started:
1.  Clone the repository and prepare the `.env` file.
2.  Start the system:
    ```bash
    astro dev start
    ```
3.  To run dbt transformations manually (from root):
    ```bash
    export $(cat .env | xargs) && dbt build --project-dir dbt/weather_data
    ```

#### Data Management Commands:
*   **Export data snapshot to MinIO (S3):**
    ```bash
    export $(cat .env | xargs) && dbt run-operation export_weather_to_s3 --args '{target_date: "2026-04-29"}' --project-dir dbt/weather_data
    ```
*   **Verify Deduplication (Bronze vs Silver):**
    ```bash
    docker exec -it clickhouse clickhouse-client --user admin --password password --query "SELECT 'Bronze' as layer, count() FROM weather_analytics.stg_weather WHERE city = 'Dubai' UNION ALL SELECT 'Silver' as layer, count() FROM weather_analytics.weather_cleaned FINAL WHERE city = 'Dubai'"
    ```
*   **TTL Policy:**
    Automatic cleanup of old data (older than 30 days) or movement to Cold Storage (MinIO) is handled by ClickHouse as defined in the `weather_cleaned.sql` model settings.

---

