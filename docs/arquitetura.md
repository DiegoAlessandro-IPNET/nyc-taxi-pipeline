# Arquitetura

```mermaid
flowchart LR
  TLC["NYC TLC<br/>yellow_tripdata_YYYY-MM.parquet"]
  ING["Python<br/>ingestion"]
  GCS["Cloud Storage<br/>raw/yellow/"]
  BQ["BigQuery<br/>raw_yellow_trips → stg_yellow_trips → mart_daily_trips"]
  JOB["Cloud Run Job"]
  SCH["Cloud Scheduler<br/>dia 3, 08:00 America/New_York"]
  LS["Looker Studio"]

  TLC --> ING
  ING --> GCS
  GCS --> BQ
  SCH --> JOB
  JOB --> ING
  JOB --> BQ
  BQ --> LS
```

## Componentes

| Peça | Responsabilidade |
| --- | --- |
| `ingestion/download.py` | Baixa o parquet mensal da TLC |
| `ingestion/gcs.py` | Grava o arquivo em `gs://{bucket}/raw/yellow/` |
| `transformations/bigquery.py` | Carrega a raw e executa os SQL |
| `transformations/sql/` | Contratos de `raw_yellow_trips`, `stg_yellow_trips` e `mart_daily_trips` |
| `scheduling/window.py` | Mês civil anterior, usado quando o job sobe sem `--month` |
| `scheduling/deploy_job.sh` | Publica o Cloud Run Job a partir deste repositório |
| `scheduling/create_scheduler.sh` | Cria o agendamento mensal que dispara o job |
| Looker Studio | Dashboard ligado a `mart_daily_trips` |

## Fonte

Os arquivos Yellow Taxi são publicados pela NYC Taxi and Limousine Commission:

https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

O nome do arquivo mensal é `yellow_tripdata_YYYY-MM.parquet`. O esquema do parquet muda entre anos. A raw deve acompanhar o arquivo do mês carregado. Colunas estáveis usadas no tratamento e no dashboard:

- `tpep_pickup_datetime`
- `tpep_dropoff_datetime`
- `passenger_count`
- `trip_distance`
- `PULocationID`
- `DOLocationID`
- `payment_type`
- `fare_amount`
- `tip_amount`
- `total_amount`

## Tabelas

| Tabela | Grão |
| --- | --- |
| `raw_yellow_trips` | Corrida, como no arquivo de origem |
| `stg_yellow_trips` | Corrida, com tipos e filtros de qualidade |
| `mart_daily_trips` | Dia de pickup, métricas para o Looker Studio |
