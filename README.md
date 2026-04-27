# Crypto Surveillance Platform

A real-time data engineering pipeline that tracks live BTC-USD price metrics from Coinbase, processes them through Kafka and Spark, transforms them with dbt, orchestrates everything with Airflow, and visualizes the results in Grafana.

## What This Does

Every second, the pipeline pulls live BTC price ticks from Coinbase's WebSocket feed. Spark processes those ticks into 1-minute windowed metrics and writes them to Postgres. Airflow runs dbt every 5 minutes to transform the raw data into clean analytics tables. Grafana reads from those tables and displays a live dashboard showing price trends, volatility, and bid/ask spread.

## Stack

- **Coinbase WebSocket API** for live BTC-USD price data
- **Apache Kafka** as the message queue between producer and consumer
- **Apache Spark** for stream processing and writing to Postgres
- **PostgreSQL** as the data store
- **dbt** for data transformation and modeling
- **Apache Airflow** for pipeline orchestration
- **Grafana** for live dashboard visualization
- **Docker** to run the full stack locally

## Architecture

```
Coinbase WebSocket
      |
   Producer
      |
    Kafka
      |
Spark Streaming
      |
  PostgreSQL (ticker_metrics)
      |
     dbt (every 5 mins via Airflow)
      |
  analytics tables
      |
   Grafana
```

## Data Models

**staging.stg_ticker_metrics** - cleans and standardizes raw ticker data

**public.fct_price_metrics** - enriched 1-minute price windows with:
- avg, min, max price
- bid/ask spread and spread percentage
- price change vs previous window
- volatility percentage

**public.daily_market_summary** - daily aggregates with high, low, range, and avg volatility

## How to Run

**Prerequisites:** Docker, Python 3.10+, Java (for Spark)

**1. Start all containers**
```bash
docker-compose up -d
```

**2. Start the producer** (fetches live data from Coinbase)
```bash
cd producer
python coinbase_ws_producer.py
```

**3. Start the Spark consumer** (processes data into Postgres)
```bash
cd spark
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0 stream_processor.py
```

**4. Open Airflow** at http://localhost:8080 (admin/admin) and enable the DAG

**5. Open Grafana** at http://localhost:3000 (admin/admin) to view the dashboard

## Environment Variables

Create a `.env` file in the root directory with:

```
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=coinbase_ticker
POSTGRES_URL=jdbc:postgresql://localhost:5432/crypto_db
POSTGRES_USER=admin
POSTGRES_PASSWORD=your_password
S3_BUCKET=your_bucket_name
AWS_REGION=us-east-1
```

## Grafana Dashboard

The dashboard includes:

- Live BTC price time series
- Volatility percentage over time
- Bid/ask spread tracker
- Daily market summary with high, low, range, and volatility

## Project Structure

```
crypto-surveillance-platform/
├── producer/               # Coinbase WebSocket producer
├── spark/                  # Spark streaming consumer
├── dbt/                    # dbt models and transformations
│   └── crypto_surveillance/
│       └── models/
│           ├── staging/
│           └── marts/
├── airflow/
│   └── dags/               # Airflow DAG definition
├── docker-compose.yml
└── .env.example
```