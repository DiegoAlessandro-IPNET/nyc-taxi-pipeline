# NYC Taxi Pipeline

Pipeline de dados de ponta a ponta com as corridas Yellow Taxi da TLC (Nova York), feito no lab-da-academy no GCP. Uma ingestão em Python, executada como Cloud Run Job, baixa os arquivos mensais da TLC, guarda os originais no Cloud Storage e carrega e trata os dados no BigQuery em camadas bronze, silver e gold. Um dashboard no Looker Studio responde às consultas obrigatórias.

- **Período:** qualquer mês de **2011-01 em diante**, do download até o gold. 2009 e 2010 ficam fora, porque têm outro layout ([escopo](docs/schema/escopo.md)).
- **Dashboard:** mostra qualquer período carregado, com **2022** como padrão.
- **Versão atual:** [v1.2.0](https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/releases/tag/v1.2.0), com o Dataform num projeto próprio do GCP criado pelo Terraform e trava de bytes por dry run antes de cada execução. A [v1.0.0](https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/releases/tag/v1.0.0), entregue na revisão de 03/12/2026, é a que roda no lab-da-academy ([CHANGELOG](CHANGELOG.md)).

## Arquitetura

```
Cloud Scheduler (mensal, mês M-2)
        │
        ▼
Cloud Run Job  diego-nyc-taxi-pipeline   (ingestion/, imagem no Artifact Registry)
        │  baixa o Parquet da TLC e confere o rodapé
        ▼
Cloud Storage  gs://diego-nyc-taxi/raw/   (arquivo original, intacto)
        │  load job
        ▼
BigQuery
  diego_bronze  yellow_trips_AAAAMM (um mês por tabela, schema original),
                catalogo_schemas, log_execucoes, taxi_zone_lookup
        │  SQL tolerante a schema (partição do mês)
  diego_silver  yellow_trips (schema único, particionada por mês)
        │  DELETE + INSERT só dos meses carregados
  diego_gold    agg_corridas_dia (agregado por dia)
        │  CREATE OR REPLACE
  diego_gold    agg_q2_um_dia, agg_q3_por_pagamento,
                agg_q4_corridas_invalidas, agg_q6_destinos (tabelas de consumo)
        │
        ▼
Looker Studio  (período escolhido no relatório)
```

| Recurso | Valor |
|---|---|
| Projeto e região | `lab-da-academy`, `us-central1` |
| Bucket | `diego-nyc-taxi` |
| Datasets | `diego_bronze`, `diego_silver`, `diego_gold` |
| Cloud Run Job | `diego-nyc-taxi-pipeline` (1 GiB, 1 h, sem novas tentativas) |
| Imagem em uso | `us-central1-docker.pkg.dev/lab-da-academy/diego-nyc-taxi/pipeline:v1.0.0` (mesma imagem de `:ad178fce207c`) |
| Conta de serviço | `diego-nyc-taxi-pipeline@lab-da-academy.iam.gserviceaccount.com` |

No ambiente pessoal (projeto próprio do GCP, criado pelo Terraform em `infra/`), a silver, o gold e as tabelas de consumo saem do **Dataform** (`definitions/` e `includes/`): o job carrega o bronze e dispara o Dataform no fim. O SQL compilado é o mesmo do caminho Python. A imagem em uso lá é `us-central1-docker.pkg.dev/nyc-taxi-517614/nyc-taxi/pipeline:v1.2.0` (mesma de `:87da9a34b561`). Detalhes em [`docs/dataform.md`](docs/dataform.md).

Cada etapa é idempotente: rodar o mesmo mês de novo substitui o que havia, sem duplicar. Cada execução grava uma linha por mês em `diego_bronze.log_execucoes`, também em caso de falha.

## Estrutura do repositório

| Pasta | Conteúdo |
|---|---|
| `ingestion/` | Código Python: download, Cloud Storage, carga no BigQuery, geração do SQL da silver e do gold, catálogo de schemas, disparo do Dataform e `Dockerfile` |
| `definitions/`, `includes/`, `workflow_settings.yaml` | Projeto do Dataform: silver, gold, consumo e conferências ([docs/dataform.md](docs/dataform.md)) |
| `transformations/ddl/` | DDLs do bronze e da silver |
| `transformations/gold/` | SQL do gold e das tabelas de consumo (`consumo/`) |
| `transformations/queries/` | Consultas Q2, Q3, Q4 e Q6 (e as de referência na silver) |
| `transformations/validacao/`, `transformations/migracoes/` | Conferência do gold por mês e migrações pontuais |
| `docs/` | Documentação de cada camada, do escopo e do dashboard |
| `scheduling/` | Agendamento e permissões do Cloud Run Job |
| `scripts/deploy.sh` | Build, push, atualização e execução do job |
| `infra/` | Terraform da infraestrutura para um projeto próprio do GCP ([infra/README.md](infra/README.md)) |
| `config/` | Nomes dos recursos de cada ambiente do GCP (`lab.env` e um modelo para outro projeto) |
| `tests/` | Testes com `pytest` |

## Como rodar

Requisitos: Python 3.12, credenciais do Google Cloud (`gcloud auth application-default login`) e as variáveis de ambiente de [`ingestion/config.py`](ingestion/config.py).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

export GCP_PROJECT_ID=lab-da-academy GCS_BUCKET=diego-nyc-taxi BQ_LOCATION=us-central1 \
       BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver BQ_DATASET_GOLD=diego_gold

python -m ingestion.bigquery_load --semear-catalogo          # uma vez, antes da 1ª carga
python -m ingestion.main --start 2022-01 --end 2022-12      # meses de 2022
python -m ingestion.main                                    # sem datas: mês M-2
```

| Opção | O que faz |
|---|---|
| `--start AAAA-MM --end AAAA-MM` | Intervalo de meses, inclusivo. Sem eles, o mês M-2 (a TLC publica com cerca de 2 meses de atraso) |
| `--dry-run` | Só lista o que faria |
| `--skip-bigquery` | Só baixa e grava no Cloud Storage |
| `--skip-transform` | Carrega bronze e catálogo, sem silver nem gold |
| `--skip-gold` | Não atualiza o gold nem as tabelas de consumo |
| `--gold-completo` | Reconstrói o gold inteiro a partir da silver, em vez de trocar só os meses carregados |

Para refazer só uma parte, sem baixar de novo:

```bash
python -m ingestion.bigquery_load --atualizar-gold 2022-01 2022-02   # gold desses meses e consumo
python -m ingestion.bigquery_load --atualizar-consumo                # só as tabelas de consumo
python -m ingestion.sql transformations/queries/q4_corridas_invalidas.sql --periodo 2022-01 2022-12 \
  | bq query --use_legacy_sql=false --location=us-central1           # uma consulta obrigatória
```

## Testes

```bash
pytest                                       # suíte padrão, sem GCP (SQL do repositório no DuckDB)
npm install -g @dataform/cli@3.2.1           # opcional: com a CLI, os testes compilam o Dataform e comparam com o Python
TLC_EPOCAS=<pasta> pytest -m tlc tests/test_pipeline_tlc.py   # Parquet reais de cada época da TLC
TLC_PARQUET=<pasta> pytest -m tlc tests/test_periodo_tlc.py   # respostas de 2022 com os Parquet reais
RODAR_TESTES_BIGQUERY=1 pytest -m bigquery   # consulta o BigQuery de verdade (gasta cota)
```

## Deploy e agendamento

A imagem é construída localmente e enviada ao Artifact Registry com a tag do commit (12 caracteres). Ao fechar uma versão, a mesma imagem recebe também a tag da versão, sem novo build:

```bash
IMG=us-central1-docker.pkg.dev/lab-da-academy/diego-nyc-taxi/pipeline
gcloud artifacts docker tags add $IMG:ad178fce207c $IMG:v1.0.0

# ambiente pessoal, a partir da v1.1.0
IMG=us-central1-docker.pkg.dev/nyc-taxi-517614/nyc-taxi/pipeline
gcloud artifacts docker tags add $IMG:20cdc2491739 $IMG:v1.1.0
gcloud artifacts docker tags add $IMG:87da9a34b561 $IMG:v1.2.0
```

```bash
DRY_RUN=1 scripts/deploy.sh deploy    # só mostra os comandos
scripts/deploy.sh deploy              # build + push + update do job
scripts/deploy.sh execute 2022-01 2022-01
```

Projeto, região, bucket, datasets, repositório de imagens e job vêm de `config/<ambiente>.env`. O padrão é `config/lab.env` (o lab-da-academy). Para outro projeto do GCP, copie `config/pessoal.env.exemplo` para `config/<nome>.env`, troque os valores e use `AMBIENTE=<nome> scripts/deploy.sh ...`. O mesmo arquivo serve para rodar a ingestão na máquina local: `set -a; source config/<nome>.env; set +a`.

Num projeto em que você é owner, a infraestrutura (bucket, datasets, conta de serviço, Artifact Registry, job, Scheduler e alerta) é criada pelo Terraform em [`infra/`](infra/README.md), que também gera o `config/<nome>.env`.

O agendamento mensal (todo dia 5, às 06:00 de Brasília) está **pendente com o owner do projeto**, que cria o job no Cloud Scheduler. O comando e as permissões estão em [`scheduling/README.md`](scheduling/README.md). Até lá, o job é executado manualmente.

## Consultas e regra de corrida válida

As consultas obrigatórias são Q2 (um dia), Q3 (por forma de pagamento), Q4 (corridas inválidas) e Q6 (destinos). As tabelas de consumo têm uma linha por dia (`data_referencia`) e só somas e contagens; médias, percentuais e rankings são calculados no Looker, depois do filtro de período.

A **corrida válida** segue o enunciado, e só a Q4 usa: `trip_distance > 0`, `total_amount > 0`, dropoff depois do pickup, duração de 60 a 10.800 s, e origem e destino entre 1 e 263. Valor nulo conta como falha. Detalhes, motivos e resultados em [`docs/schema/gold_agg_corridas_dia.md`](docs/schema/gold_agg_corridas_dia.md).

## Dashboard no Looker Studio

O Looker lê só as quatro tabelas de consumo de `diego_gold`, com um controle de período de padrão 2022 e a Q2 numa página própria (15/01/2022). O passo a passo da configuração, os campos calculados e os números de conferência estão em [`docs/looker.md`](docs/looker.md).

## Documentação

| Documento | Assunto |
|---|---|
| [`docs/schema/escopo.md`](docs/schema/escopo.md) | Por que 2011 em diante |
| [`docs/schema/diferencas.md`](docs/schema/diferencas.md) | Diferenças de schema entre as versões da TLC |
| [`docs/schema/bronze.md`](docs/schema/bronze.md) | Bronze, catálogo, log de execução e carga |
| [`docs/schema/silver_yellow_trips.md`](docs/schema/silver_yellow_trips.md) | Silver e flag de qualidade |
| [`docs/schema/gold_agg_corridas_dia.md`](docs/schema/gold_agg_corridas_dia.md) | Gold, regra de corrida válida e tabelas de consumo |
| [`docs/looker.md`](docs/looker.md) | Configuração do dashboard |
| [`docs/dataform.md`](docs/dataform.md) | Silver, gold e consumo no Dataform (ambiente pessoal) |
| [`scheduling/README.md`](scheduling/README.md) | Job, imagem e agendamento |

## Limitações conhecidas e próximos passos

- **2009 e 2010** não são processados (outro layout).
- **Teto de 10 GB por consulta do gold** (no Dataform, trava por dry run com os mesmos tetos, [docs/dataform.md](docs/dataform.md#trava-de-bytes)): reconstruir anos inteiros de 2011 a 2015 numa execução não cabe; mês a mês, sim. O gold em blocos está previsto para a 1.3.0.
- **Agendamento** pendente com o owner do lab-da-academy (Cloud Scheduler). No ambiente pessoal, o Scheduler já é criado pelo Terraform.
- **CI** com GitHub Actions rodando os testes está prevista para a 1.3.0.
- **Cloud Workflows** orquestrando o job e o Dataform é o próximo passo no ambiente pessoal.

## Versões

Versões em [SemVer](https://semver.org/lang/pt-BR/), com tag no Git e na imagem do job. Histórico no [CHANGELOG](CHANGELOG.md) e nas [releases](https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/releases).

## Uso de IA

O desenvolvimento contou com o apoio do Claude Code (Anthropic) para pesquisa, revisão e escrita de código e documentação. As decisões de arquitetura, a validação dos resultados e os commits são do autor.
