# 🚀 AtmoSync: Step-by-Step Local Run Guide

Welcome to the **AtmoSync Micro-Climate & Spoilage Arbitrage Analytics** local execution guide. This document provides an end-to-end, foolproof walkthrough for downloading, configuring, running, and visualizing the entire pipeline on your local machine.

---

## 📑 Table of Contents
1. [Prerequisites & System Requirements](#-1-prerequisites--system-requirements)
2. [Step 1: Clone the Repository](#-step-1-clone-the-repository)
3. [Step 2: Set Up Python Virtual Environment](#-step-2-set-up-python-virtual-environment)
4. [Step 3: Google Cloud & BigQuery Configuration](#-step-3-google-cloud--bigquery-configuration)
5. [Step 4: Start Apache Kafka in Docker](#-step-4-start-apache-kafka-in-docker)
6. [Step 5: Run One-Time Physics & Market Preprocessing](#-step-5-run-one-time-physics--market-preprocessing)
7. [Step 6: Initialize BigQuery Datasets & Tables](#-step-6-initialize-bigquery-datasets--tables)
8. [Step 7: Ingest Data (Instant Demo vs. Live Kafka)](#-step-7-ingest-data-choose-your-path)
9. [Step 8: Execute dbt Modeling & Spoilage Arbitrage Engine](#-step-8-execute-dbt-modeling--spoilage-arbitrage-engine)
10. [Step 9: Launch the Dashboards](#-step-9-launch-the-dashboards)
11. [Step 10: Graceful Shutdown & Cleanup](#-step-10-graceful-shutdown--cleanup)
12. [Troubleshooting & Common Pitfalls Matrix](#-troubleshooting--common-pitfalls-matrix)

---

## 📋 1. Prerequisites & System Requirements

Ensure the following tools are installed on your system before proceeding:

| Tool | Minimum Version | Purpose | Download |
|---|---|---|---|
| **Git** | 2.30+ | Clone repository and manage code | [git-scm.com](https://git-scm.com/) |
| **Python** | 3.10 – 3.14 | Run simulation, consumer, dbt, and Streamlit | [python.org](https://www.python.org/) |
| **Docker Desktop** | Latest | Run Apache Kafka 3.7.0 (KRaft mode) | [docker.com](https://www.docker.com/products/docker-desktop/) |
| **Google Cloud Account** | Free Sandbox | Data warehouse storage & analytics | [console.cloud.google.com](https://console.cloud.google.com/) |
| **Power BI Desktop** *(Optional)* | Latest (Windows) | View interactive `.pbix` business report | [powerbi.microsoft.com](https://powerbi.microsoft.com/desktop/) |

> 💡 **Free Tier Note:** BigQuery **Sandbox is 100% free** and requires no credit card. You get 10 GB of storage and 1 TB of queries each month free of charge.

---

## 📥 Step 1: Clone the Repository

Open your terminal (PowerShell or Bash) and clone the repository:

```bash
# 1. Clone the repository
git clone https://github.com/Nabamit/AtmoSync-Micro-Climate-Arbitrage-Analytics.git

# 2. Change into the project directory
cd AtmoSync-Micro-Climate-Arbitrage-Analytics
```

---

## 🐍 Step 2: Set Up Python Virtual Environment

Create an isolated virtual environment to prevent package conflicts:

### Windows (PowerShell):
```powershell
# 1. Create virtual environment
python -m venv venv

# 2. Activate virtual environment
.\venv\Scripts\activate

# 3. Upgrade pip
python -m pip install --upgrade pip

# 4. Install all project requirements
pip install -r requirements.txt
```

### macOS / Linux:
```bash
# 1. Create virtual environment
python3 -m venv venv

# 2. Activate virtual environment
source venv/bin/activate

# 3. Upgrade pip
pip install --upgrade pip

# 4. Install all project requirements
pip install -r requirements.txt
```

**Verification:** Test that core packages are available:
```bash
python -c "import streamlit, dbt, kafka, google.cloud.bigquery; print('Environment Ready!')"
```

---

## 🔑 Step 3: Google Cloud & BigQuery Configuration

AtmoSync connects to Google BigQuery using a Google Cloud Service Account.

### 3.1 Create a GCP Project & Service Account Key
1. Go to [Google Cloud Console](https://console.cloud.google.com/).
2. Create a new project (e.g. `atmosync-analytics`) and note down your **Project ID** (e.g. `ferrous-coda-515405-q2`).
3. Navigate to **IAM & Admin ➔ Service Accounts**.
4. Click **+ CREATE SERVICE ACCOUNT**, name it `atmosync-runner`, and grant the **BigQuery Admin** role (or *BigQuery Data Editor* + *BigQuery Job User*).
5. Click **Done**.
6. Click the three dots (⋮) next to the newly created service account ➔ **Manage keys** ➔ **ADD KEY** ➔ **Create new key** ➔ **JSON**.
7. Save the downloaded `.json` file into the root of this project and rename it to:
   ```text
   service-account-key.json
   ```

> ⚠️ **Organization Policy Note:** If key creation is blocked with `iam.disableServiceAccountKeyCreation is enforced`, navigate to **IAM & Admin ➔ Organization Policies**, search for **Disable service account key creation**, click **Edit Policy**, choose **Override parent's policy**, and toggle Enforcement to **Off**.

### 3.2 Configure `.env` File
Copy the example environment file:
```powershell
# Windows PowerShell
Copy-Item .env.example .env

# macOS / Linux
cp .env.example .env
```

Open `.env` in a text editor and update your `GCP_PROJECT_ID`:
```ini
# Google Cloud Platform & BigQuery Configuration
GCP_PROJECT_ID=your-actual-project-id-here
BQ_LOCATION=US
BQ_RAW_DATASET=weather_raw
BQ_ANALYTICS_DATASET=weather_analytics
GOOGLE_APPLICATION_CREDENTIALS=service-account-key.json

# Simulation & Voyage Parameters
AISSTREAM_API_KEY=
AIS_MODE=sim
SIM_BACKFILL_HOURS=24
SIM_HOURS_AT_SEA=30
AVOCADO_CSV=avocado-updated-2020.csv
```

---

## 🐳 Step 4: Start Apache Kafka in Docker

AtmoSync uses Apache Kafka in **KRaft mode** (no ZooKeeper required):

1. **Launch Docker Desktop** on your computer and make sure the engine is running (whale icon shows green).
2. Start Kafka in detached mode from the project root:
   ```bash
   docker compose up -d
   ```
3. Verify that the Kafka container is running:
   ```bash
   docker ps
   ```
   *Expected output: Container `kafka` is running with port `0.0.0.0:9092->9092/tcp`.*

---

## 🥑 Step 5: Run One-Time Physics & Market Preprocessing

Before generating telemetry, run the physics calibration and market normalization scripts:

```powershell
# 1. Downloads Zenodo empirical IoT measurements and extracts door opening delta signature
python scripts/prepare_door_signature.py

# 2. Cleans and structures historical wholesale avocado price indices
python scripts/prepare_avocado_prices.py
```

*Outputs produced in `data/processed/`:*
- `door_open_signature.csv` (Calibrated thermal curves)
- `avocado_prices_clean.csv` (Price indices per port region)

---

## 🗄️ Step 6: Initialize BigQuery Datasets & Tables

Create the Google BigQuery datasets and partitioned raw tables:

```powershell
# 1. Create datasets (weather_raw and weather_analytics)
python scripts/setup_bigquery.py

# 2. Create the 4 partitioned raw landing tables
python scripts/setup_atmosync_tables.py
```

*Tables created under `weather_raw`:*
- `raw_container_telemetry` (Time-series container IoT readings, partitioned by day)
- `raw_vessel_position` (AIS latitude, longitude, speed over ground, partitioned by day)
- `raw_route_weather` (Open-Meteo ambient marine swell and temperature, partitioned by day)
- `raw_market_price` (Spot avocado market prices per port, partitioned by day)

---

## ⚡ Step 7: Ingest Data (Choose Your Path)

You can choose either the **Instant Demo (Path A)** for immediate results or **Live Kafka Streaming (Path B)** for full continuous simulation.

### 🚀 Path A: Instant Demo / Quick Seed (Recommended)
If you want to immediately populate BigQuery with 24 hours of telemetry, vessel positions, weather data, and refrigeration fault drift:

```powershell
python scripts/seed_atmosync_data.py
```
*This instantly loads realistic telemetry for container `CONT-A` (experiencing refrigeration failure and door events) and container `CONT-B` (nominal baseline control) directly into BigQuery.*

---

### 📡 Path B: Full Live Kafka Streaming
To run continuous live streaming with independent real-time producers, open **5 separate terminal windows** (activating the virtual environment `.\venv\Scripts\activate` in each):

* **Terminal 1: Kafka Consumer (Loads streaming batches to BigQuery)**
  ```powershell
  python ingestion/consumer_atmosync.py
  ```
* **Terminal 2: Container Telemetry Simulator**
  ```powershell
  python ingestion/container_simulator.py
  ```
* **Terminal 3: Ship Position Tracker (AIS)**
  ```powershell
  python ingestion/ais_producer.py
  ```
* **Terminal 4: Route Weather & Marine Swell Producer**
  ```powershell
  python ingestion/weather_producer.py
  ```
* **Terminal 5: Spot Market Price Producer**
  ```powershell
  python ingestion/market_producer.py
  ```

---

## 🔄 Step 8: Execute dbt Modeling & Spoilage Arbitrage Engine

With raw data landed in BigQuery, run **dbt Core** to execute the analytical pipeline:

```powershell
# 1. Load business reference seeds (commodity params, port coordinates, shipments)
dbt seed --project-dir weather_dbt --profiles-dir weather_dbt

# 2. Run all dbt staging views and analytical mart tables
dbt run --project-dir weather_dbt --profiles-dir weather_dbt

# 3. Validate data quality and integrity (all 14 tests)
dbt test --project-dir weather_dbt --profiles-dir weather_dbt
```

### What dbt Computes:
- **`stg_container_telemetry`**: Cleans sensor readings and calculates temperature anomalies.
- **`stg_route_weather`**: Merges sea swell, wave height, and ambient weather.
- **`stg_vessel_position`**: Computes vessel speed, ETA, and distance to destination.
- **`stg_market_prices`**: Normalizes wholesale produce prices per port.
- **`fct_container_spoilage`**: Evaluates kinetic $Q_{10}$ shelf-life decay factor and remaining usable hours.
- **`fct_spoilage_arbitrage`**: Compares net financial outcomes between sticking to the original destination vs. rerouting to alternative ports.

---

## 📊 Step 9: Launch the Dashboards

### 🌐 Plan A: Streamlit Interactive Web Application
Launch the real-time interactive operations center:

```powershell
streamlit run dashboard/app.py
```

1. Open your browser at `http://localhost:8501`.
2. From the left sidebar navigation, select **`1_AtmoSync_Containers`**.
3. **Explore Dashboard Features:**
   - **Executive Reroute Alert:** Highlights immediate container reroute recommendations based on spoilage risk.
   - **Container Telemetry History:** 24-hour thermal curves showing cooling failure and door opening events.
   - **Marine Swell & Vibration Impact:** Correlates ocean wave height with internal vibration anomalies.
   - **Live Vessel Map:** Real-time ship coordinates and port destinations.
   - **Arbitrage Decision Matrix:** Financial breakdown of saved revenue vs. salvage penalties.

---

### 📈 Plan B: Power BI Desktop Report (Optional)
If you have Power BI Desktop installed on Windows:
1. Double-click to open:
   ```text
   powerBI/AtmoSync-Micro-Climate-Arbitrage-Analytics.pbix
   ```
2. Click **Refresh** on the Home ribbon to pull the latest curated marts directly from BigQuery.
3. Interact with executive slicers, port heatmaps, and financial arbitrage visuals.

---

## 🛑 Step 10: Graceful Shutdown & Cleanup

When you have finished testing or demonstrating:

1. **Stop Streamlit:** Press `Ctrl + C` in the Streamlit terminal window.
2. **Stop Kafka Streaming:** Press `Ctrl + C` in each running producer/consumer terminal.
3. **Stop Docker Kafka Container:**
   ```bash
   docker compose down
   ```
4. **Deactivate Virtual Environment:**
   ```powershell
   deactivate
   ```

---

## 🛠️ Troubleshooting & Common Pitfalls Matrix

| Symptom / Error | Root Cause | Solution |
|---|---|---|
| `docker: error during connect: ... open //./pipe/docker_engine: The system cannot find the file specified` | Docker Desktop is not running | Launch Docker Desktop from the Windows Start menu and wait for the status bar icon to turn green. |
| `kafka.errors.NoBrokersAvailable` | Kafka container is not yet initialized or crashed | Run `docker ps` to verify container is healthy. If down, run `docker compose up -d`. Wait 5-10 seconds before running producers. |
| `google.auth.exceptions.DefaultCredentialsError` | `service-account-key.json` is missing or invalid | Ensure `service-account-key.json` is placed in the project root and matches `GOOGLE_APPLICATION_CREDENTIALS` in `.env`. |
| `403 Access Denied / Cannot create service account keys` | GCP Org policy prevents external JSON key creation | In GCP Console, open **IAM & Admin ➔ Organization Policies**, search for `Disable service account key creation`, click **Edit**, select **Override parent's policy**, and toggle enforcement to **Off**. |
| `dbt Database error: Dataset was not found in location US` | Mismatched dataset region | Check `.env` and `weather_dbt/profiles.yml`. Ensure `location` is set to `US` (or your chosen BigQuery region). |
| `FileNotFoundError: data/processed/door_open_signature.csv` | Preprocessing step was skipped | Run `python scripts/prepare_door_signature.py` to generate the calibrated physics profile. |
| `Address already in use: 8501` | An existing Streamlit instance is running | Kill the existing process (`Stop-Process -Name streamlit` on PowerShell) or run on another port: `streamlit run dashboard/app.py --server.port 8502`. |

---

## 🎯 Quick Command Cheat-Sheet

```powershell
# 1. Activate Environment
.\venv\Scripts\activate

# 2. Start Kafka
docker compose up -d

# 3. Seed Demo Data to BigQuery
python scripts/seed_atmosync_data.py

# 4. Run dbt Transformations
dbt seed --project-dir weather_dbt --profiles-dir weather_dbt
dbt run --project-dir weather_dbt --profiles-dir weather_dbt
dbt test --project-dir weather_dbt --profiles-dir weather_dbt

# 5. Launch Dashboard
streamlit run dashboard/app.py
```
pandas supports a variety of indexing and subsetting techniques, allowing data to be selected by label, index, or Boolean conditions. For example, df[df['col1'] > 5] will return all rows in the DataFrame df for which the value of the column col1 exceeds 5.[4]: 126–128  The library also implements grouping operations based on the split-apply-combine approach, enabling users to aggregate, transform, or restructure data according to column values or functions applied to index labels. For example, df['col1'].groupby(df['col2']) groups the data in 'col1' by their values in 'col2', while df.groupby(lambda i: i % 2) groups all data in the whole DataFrame by whether their index is even.[4]: 253–259 

The library also provides extensive tools for transforming, filtering and summarizing data. Users may apply arbitrary functions to Series and DataFrames,[4]: 132  and because the library is built on top of Numpy, most NumPy functions can be applied directly to pandas objects as well.[11]: 115  The library also includes built-in operations for arithmetic operations, string processing, and descriptive statistics such as mean, median, and standard deviation.[4]: 139, 211  These built-in functions are designed to handle missing data, usually represented by the floating-point value NaN.[4]: 142–143 

In addition, pandas includes tools for reorganizing data into different structural formats, with methods that can reshape tabular data between "wide" and "long" formats and pivot values based on column labels.[13] pandas also implements a flexible set of relational operations for combining datasets. For instance, merge() links row in DataFrames based on one or more shared keys or indices, supporting one-to-one, one-to-many, and many-to-many relationships in a manner analogous to join operations in relational databases like SQL.[14] DataFrames can also be concatenated or stacked together along an axis through the concat() method, and overlapping data can be further spliced together using combine_first() to fill in missing values.[14]

Furthermore, the library includes specialized support for working with time-series data. Features include the ability to interpolate values and filter using a range of timestamps,[4]: 316–317  such as data['1/1/2023':'2/2/2023'] , which will return all dates between January 1 and February 2.[4]: 295  Missing values in time-series data are represented by a dedicated NaT (Not a Timestamp) object, instead of the NaN value it uses elsewhere.[4]: 292 
