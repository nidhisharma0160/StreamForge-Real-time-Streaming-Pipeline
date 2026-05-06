# Streamforge Data Platform

Streamforge is an end-to-end data platform simulating a real-world clickstream analytics system using local, containerized tools.

## Medallion Architecture

```mermaid
flowchart TD
    subgraph Generators
        F[Python Faker]
    end

    subgraph Streaming Broker
        K[Kafka]
    end

    subgraph Ingestion
        S[Spark Structured Streaming]
    end

    subgraph Storage: MinIO S3
        I_B[(Bronze: Iceberg)]
    end
    
    subgraph Transformation: dbt + DuckDB
        D_S[(Silver: DuckDB Views)]
        D_G[(Gold: DuckDB Marts)]
    end
    
    subgraph Orchestration & Quality
        A[Airflow]
        GE[Great Expectations]
    end
    
    subgraph Visualization
        ST[Streamlit Dashboard]
    end

    F -->|Clickstream JSON| K
    K -->|Consume| S
    S -->|Write| I_B
    I_B -->|Read & Transform| D_S
    D_S -->|Aggregate| D_G
    D_G -->|Query| ST
    
    A -.->|Trigger Hourly| S
    A -.->|Trigger Daily| D_S
    A -.->|Validate| GE
```

## Setup & Execution

### 1. Start Infrastructure
Run the following command to start all services:
```bash
docker-compose up -d --build
```
This will start:
- **Kafka** (Port 9092)
- **MinIO** (Ports 9000 & 9001)
- **Spark** (Master on 7077, Web UI on 8080)
- **Airflow** (Webserver on 8081)
- **Streamlit** (Port 8501)
- **Producer** (Clickstream Generator)

### 2. Services & UIs
- **MinIO Console**: http://localhost:9001 (User: `minioadmin` / Pass: `minioadmin`)
- **Spark UI**: http://localhost:8080
- **Airflow UI**: http://localhost:8081 (User: `admin` / Pass: `admin`)
- **Streamlit Dashboard**: http://localhost:8501

### 3. Pipeline Execution (via Airflow)
To run the full pipeline, log into Airflow and trigger the DAGs in this order:
1. **`hourly_ingestion`**: Reads generated clickstream data from Kafka and writes to Iceberg Bronze tables in MinIO.
2. **`daily_dbt_run`**: Transforms Bronze data into Silver and Gold tables using DuckDB, and validates data quality with Great Expectations.
3. **`monthly_archive`**: Simulates archival/maintenance tasks.

Once the pipeline completes, open the Streamlit dashboard to view the Gold tier analytics!
