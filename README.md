# Lab de Engenharia de Dados — NYC Yellow Taxi

Template de partida para o lab de estágio. Faça fork deste repositório, ou clone e publique um repositório novo, e implemente o pipeline no seu fork.

O fluxo vai do arquivo mensal da TLC até um dashboard no Looker Studio.

1. Baixar o parquet Yellow Taxi com Python.
2. Gravar o arquivo bruto no Cloud Storage.
3. Carregar e tratar os dados no BigQuery.
4. Agendar a execução.
5. Publicar um dashboard no Looker Studio sobre a tabela mart.
6. Documentar a solução em `docs/apresentacao.md` e apresentar.

A orquestração já chama as etapas nesta ordem. As funções de download, upload, carga, SQL e mês anterior estão em `NotImplementedError` e são a sua implementação. O diagrama está em [docs/arquitetura.md](docs/arquitetura.md).

## Estrutura

```text
ingestion/                 download da TLC e upload ao Cloud Storage
transformations/sql/       raw, staging e mart
scheduling/                mês anterior, Cloud Run Job e Cloud Scheduler
pipeline/                  configuração e entrada do pipeline
docs/arquitetura.md        diagrama e contratos das tabelas
docs/apresentacao.md       roteiro da apresentação
```

Nomes fixos do lab:

| Recurso | Nome |
| --- | --- |
| Objeto no bucket | `raw/yellow/yellow_tripdata_YYYY-MM.parquet` |
| Raw | `raw_yellow_trips` |
| Staging | `stg_yellow_trips` |
| Mart | `mart_daily_trips` |

## Pré-requisitos

- Python 3.11 ou superior
- [Google Cloud SDK](https://cloud.google.com/sdk/docs/install)
- Projeto GCP com faturamento ativo
- Permissão para criar bucket, dataset, service accounts, Cloud Run Job e Cloud Scheduler

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Preencha `.env`:

| Variável | Uso |
| --- | --- |
| `GCP_PROJECT` | ID do projeto |
| `GCS_BUCKET` | Bucket dos arquivos brutos |
| `BQ_DATASET` | Dataset BigQuery. O exemplo usa `nyc_taxi` |
| `BQ_LOCATION` | Local do dataset e do bucket. O exemplo usa `US` |
| `REGION` | Região do Cloud Run e do Scheduler |
| `PIPELINE_SA` | Service account que executa o job |
| `SCHEDULER_SA` | Service account que dispara o job |

Autentique a máquina local com Application Default Credentials. Não coloque arquivo de chave dentro do repositório.

```bash
gcloud auth login
gcloud auth application-default login
gcloud config set project "$GCP_PROJECT"
```

Carregue as variáveis do `.env` no shell antes dos comandos `gcloud` e dos scripts:

```bash
set -a
source .env
set +a
```

## Execução local

Implemente as funções pendentes e rode um mês fechado:

```bash
python -m pipeline --month 2024-01
```

O mesmo comando pelo Makefile:

```bash
make run MONTH=2024-01
```

Sem `--month`, o processo chama `scheduling.window.previous_month` e processa o mês civil anterior. É esse o comportamento do job agendado.

```bash
python -m pipeline
```

Testes do template:

```bash
pytest
```

O arquivo baixado fica em `data/raw/`. Essa pasta não entra no Git.

## Deploy na GCP

Ative as APIs:

```bash
gcloud services enable \
  storage.googleapis.com \
  bigquery.googleapis.com \
  run.googleapis.com \
  cloudbuild.googleapis.com \
  artifactregistry.googleapis.com \
  cloudscheduler.googleapis.com \
  iam.googleapis.com \
  --project "$GCP_PROJECT"
```

Crie o bucket e o dataset. Bucket e dataset precisam da mesma localização (`BQ_LOCATION`).

```bash
gcloud storage buckets create "gs://${GCS_BUCKET}" \
  --project "$GCP_PROJECT" \
  --location "$BQ_LOCATION" \
  --uniform-bucket-level-access

bq --location="$BQ_LOCATION" mk --dataset "${GCP_PROJECT}:${BQ_DATASET}"
```

Crie as service accounts:

```bash
gcloud iam service-accounts create nyc-taxi-pipeline \
  --project "$GCP_PROJECT" \
  --display-name "NYC taxi pipeline"

gcloud iam service-accounts create nyc-taxi-scheduler \
  --project "$GCP_PROJECT" \
  --display-name "NYC taxi scheduler"
```

Grave os e-mails no `.env`:

```text
PIPELINE_SA=nyc-taxi-pipeline@${GCP_PROJECT}.iam.gserviceaccount.com
SCHEDULER_SA=nyc-taxi-scheduler@${GCP_PROJECT}.iam.gserviceaccount.com
```

Conceda acesso. A conta do pipeline grava no bucket, carrega e consulta o BigQuery.

```bash
gcloud storage buckets add-iam-policy-binding "gs://${GCS_BUCKET}" \
  --member "serviceAccount:${PIPELINE_SA}" \
  --role "roles/storage.objectAdmin"

gcloud projects add-iam-policy-binding "$GCP_PROJECT" \
  --member "serviceAccount:${PIPELINE_SA}" \
  --role "roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding "$GCP_PROJECT" \
  --member "serviceAccount:${PIPELINE_SA}" \
  --role "roles/bigquery.jobUser"
```

Publique o job. O binding do Scheduler só pode ser aplicado depois que o job existe. A conta do scheduler apenas dispara a execução.

```bash
./scheduling/deploy_job.sh
gcloud run jobs add-iam-policy-binding nyc-taxi-pipeline \
  --project "$GCP_PROJECT" \
  --region "$REGION" \
  --member "serviceAccount:${SCHEDULER_SA}" \
  --role "roles/run.invoker"
./scheduling/create_scheduler.sh
```

`deploy_job.sh` publica um Cloud Run Job a partir do código deste diretório, com timeout de 1 hora. `create_scheduler.sh` cria um HTTP job do Cloud Scheduler às 08:00 de America/New_York, no dia 3 de cada mês, chamando `:run` do job. O container sobe sem `--month` e processa o mês anterior.

Dispare uma execução manual:

```bash
gcloud run jobs execute nyc-taxi-pipeline \
  --project "$GCP_PROJECT" \
  --region "$REGION" \
  --wait
```

## Looker Studio

Crie o relatório no [Looker Studio](https://lookerstudio.google.com/) com o conector BigQuery, no projeto e dataset deste lab, tabela `mart_daily_trips`.

O relatório precisa mostrar:

- corridas por dia
- soma de `total_amount` por dia
- distância média por dia
- zonas de embarque com mais corridas
- distribuição por `payment_type`

Coloque o link do relatório em `docs/apresentacao.md`.

## Tratamento esperado

`stg_yellow_trips` guarda corridas do mês do arquivo, com:

- distância maior que zero
- `total_amount` maior que zero
- desembarque depois do embarque
- duração de até 24 horas

`mart_daily_trips` agrega a staging por dia de pickup e sustenta os gráficos acima, incluindo a zona de embarque e a forma de pagamento usadas no dashboard.

## Definição de pronto

- Um mês roda localmente com `python -m pipeline --month YYYY-MM`.
- O parquet está em `gs://{bucket}/raw/yellow/`.
- `raw_yellow_trips`, `stg_yellow_trips` e `mart_daily_trips` existem no dataset.
- O Cloud Run Job executa sem `--month` e o Cloud Scheduler dispara essa execução.
- O Looker Studio lê `mart_daily_trips`.
- `docs/apresentacao.md` está preenchido e a solução foi apresentada.
