# Bronze: `diego_bronze`

O bronze guarda os dados como vieram da TLC, sem corrigir nada, mais as tabelas de controle da ingestão. Os DDLs ficam em [`transformations/ddl/bronze/`](../../transformations/ddl/bronze/).

| Tabela | Criada por | Como é gravada (idempotente) |
|---|---|---|
| `yellow_trips_AAAAMM` | load job do Parquet | `WRITE_TRUNCATE`: rodar de novo substitui a tabela do mês |
| `catalogo_schemas` | DDL; semeada com o CSV do catálogo | `MERGE` por `mes_referencia` |
| `log_execucoes` | DDL | 1 linha nova por execução e mês (load job JSON com `WRITE_APPEND`) |
| `taxi_zone_lookup` | DDL | load job do CSV com `WRITE_TRUNCATE` |

## `yellow_trips_AAAAMM` (uma tabela por mês)

- É uma cópia fiel do Parquet de `gs://diego-nyc-taxi/raw/ano=AAAA/mes=MM/`, no **schema original**: sem renomear nem converter, e sem partição. A única exceção são as colunas vazias sem tipo (abaixo).
- Não tem DDL, porque o schema vem do próprio arquivo. Cada mês pode ter uma versão diferente (ver [`diferencas.md`](diferencas.md)), e por isso há uma tabela por mês.
- Depois de cada load, a ingestão remove a expiração da tabela (equivale a `ALTER TABLE ... SET OPTIONS (expiration_timestamp = NULL)`) e confere. Se a expiração continuar, o mês falha.
- Colunas que a silver não conhece (ex.: `request_source`, a partir de 2026-06) continuam aqui. A silver as ignora e registra um aviso em `log_execucoes.avisos`.
- **Primeira carga real:** 2022-01, rodada duas vezes para conferir que nada duplica.
- **Colunas vazias sem tipo (#3):** 114 dos 189 meses catalogados (versões v2 a v6, entre 2011-02 e 2020-10, como 2015-01 e 2019-01) trazem `airport_fee`, `congestion_surcharge` ou `improvement_surcharge` inteiras vazias, com tipo Arrow `null`.
  - **Por que não carregar direto:** no Parquet, `null` é `INT32` com tipo lógico `Null`, combinação que a [tabela de conversões do BigQuery](https://docs.cloud.google.com/bigquery/docs/loading-data-cloud-storage-parquet#type_conversions) não lista ("Other combinations of Parquet types and converted types are not supported"). O BigQuery pode aceitar, mas a ingestão não depende disso.
  - **O que a ingestão faz** (`ingestion/copia_carga.py`): nesses meses, o load lê uma cópia em que a coluna vazia vira `INT32` comum, o tipo físico que ela já tem. No bronze, a coluna aparece como `INT64`, toda `NULL`, com o nome e a posição originais. Nada mais muda.
  - **O original fica intacto** em `raw/`, e é ele que o catálogo descreve (com o tipo `null`). A cópia fica em `gs://diego-nyc-taxi/carga/ano=AAAA/mes=MM/` só durante o load e depois é apagada.
  - **Os outros meses** (2022 inclusive) são carregados direto do original, como antes. A correção não muda o schema da silver nem do gold e não pede reconstrução de nenhuma tabela.
  - **Custo no job:** no maior mês (2012-03, 16,1 milhões de linhas), cerca de 1 min e 700 MiB de memória, dentro do limite de 1 GiB.
- A silver é gerada a partir daqui por [`ingestion/silver_sql.py`](../../ingestion/silver_sql.py).

## `catalogo_schemas`

1 linha por arquivo mensal da TLC, com os mesmos campos e a mesma ordem de [`catalogo_schemas.csv`](catalogo_schemas.csv). A única diferença é `colunas`, que no BigQuery é `ARRAY<STRUCT<nome, tipo>>` e no CSV é JSON.

**Como é preenchida:**
- **Semeada uma vez** com o CSV do passo 0 (2011-01..2026-09): `python -m ingestion.bigquery_load --semear-catalogo`.
- **Por isso descreve arquivos, não cargas:** tem meses que não estão no bronze. Para saber o que foi carregado, use `log_execucoes`.
- **Por que semear:** as versões ficam iguais às do CSV e dos docs (ex.: `v7` em 2022). Sem isso, o catálogo do BigQuery começaria vazio e o schema de 2022 viraria `v1`.
- **Atualização na carga:** a ingestão lê as versões (hash → versão) do BigQuery no início da execução e faz `MERGE` da linha de cada mês carregado, a partir do rodapé do arquivo baixado. Rodar de novo não duplica.
- **Catálogo vazio:** a ingestão se recusa a rodar e pede para semear antes.
- **Na imagem do Cloud Run:** o CSV não vai junto. O BigQuery é a fonte das versões.

`schema_version` só acrescenta: um hash já catalogado mantém a versão, e um hash novo recebe a próxima. O semeio confere isso e recusa um hash com duas versões ou uma versão com dois hashes.

**Limitação conhecida:**
- Uma versão nova criada pela ingestão (um arquivo republicado ou um mês novo com outro schema) só existe no BigQuery.
- Antes de regenerar o CSV com o `schema_catalog`, conferir as versões gravadas no BigQuery, para que a próxima versão não seja dada duas vezes.

**Exceção única (01/12/2026):** quando o escopo passou a ser 2011-01 em diante, o catálogo foi regenerado do zero, com as versões em ordem cronológica (v1 = 2011-01 ... v10 = 2026-06). Antes, a v1 era 2023-01 e a v2 era 2023-02..2024-12. A renumeração foi segura porque nenhuma linha da silver tinha `schema_version`: a carga no BigQuery ainda não existia. Daqui em diante, a regra vale sem exceção.

## `log_execucoes`

| Coluna | Conteúdo |
|---|---|
| `execucao_id` | O mesmo para todos os meses de uma execução |
| `mes_referencia`, `inicio`, `fim` | Mês processado e duração |
| `status` | `SUCESSO`, `FALHA` ou `INDISPONIVEL` (mês ainda não publicado: a CDN responde 403). Diante de um 403, a ingestão confere o `taxi_zone_lookup.csv`, que sempre existe: se ele também falhar, a CDN está bloqueando o IP por excesso de requisições, e o mês fica como `FALHA` (`OrigemBloqueada`), não como `INDISPONIVEL` |
| `linhas_arquivo`, `linhas_bronze`, `linhas_silver` | Contagens em cada etapa; devem ser iguais num mês com sucesso |
| `linhas_descartadas` | Linhas do mês na silver com `flag_qualidade` diferente de `OK`. Nenhuma linha é apagada: o número só mede problemas técnicos. O gold usa todas as corridas e conta as inválidas pela regra de corrida válida ([`gold_agg_corridas_dia.md`](gold_agg_corridas_dia.md)) |
| `mensagem_erro` | Preenchida quando `status = 'FALHA'` |
| `avisos` | Drift de schema que não impede a carga, separado por `; `: `COLUNA_DESCONHECIDA` (a coluna fica só no bronze) e `TIPO_INCOMPATIVEL` (a coluna vira `NULL` na silver). O status continua `SUCESSO`. `NULL` se não houver aviso |

O log é gravado também quando o mês falha. A coluna `avisos` veio depois da primeira versão do DDL. Se a tabela já existir sem ela, o DDL a acrescenta com `ADD COLUMN IF NOT EXISTS`, então rodar o DDL de novo basta.

Para ver os avisos:

```sql
SELECT mes_referencia, status, avisos
FROM `lab-da-academy.diego_bronze.log_execucoes`
WHERE avisos IS NOT NULL
ORDER BY inicio DESC
```

## `taxi_zone_lookup`

- Mantém os nomes de coluna do CSV da TLC (`LocationID`, `Borough`, `Zone`, `service_zone`), com 265 zonas.
- É recarregada a cada execução com `WRITE_TRUNCATE`, passando o schema lido da própria tabela, para que a carga não troque nomes nem tipos.
- A silver faz o join por `LocationID`, deduplicado no SQL gerado.

## Carga (`ingestion/bigquery_load.py`, chamado pelo `ingestion/main.py`)

**Uma vez por execução:**
- ler as versões do catálogo;
- baixar o CSV de zonas, gravar no GCS e carregar em `taxi_zone_lookup`.

**Para cada mês:**
1. baixar o arquivo e validar o rodapé;
2. gravar no GCS;
3. fazer o `MERGE` da linha do catálogo;
4. carregar o bronze. O mês falha se `linhas_bronze ≠ linhas_arquivo`;
5. refazer a partição do mês na silver e contar. O mês falha se `linhas_silver ≠ linhas_bronze`;
6. gravar 1 linha em `log_execucoes`, também em falha e em mês indisponível.

**No fim:** trocar no gold (`agg_corridas_dia`) só os meses que deram certo, quaisquer que sejam. Com `--gold-completo`, reconstruir a tabela inteira. Se o gold mudou, refazer as tabelas de consumo. Ver [`gold_agg_corridas_dia.md`](gold_agg_corridas_dia.md#como-montar).

**Teto de custo:** toda consulta leva `maximum_bytes_billed`. Acima dele, o BigQuery recusa a consulta sem cobrar:

| Consulta | Teto |
|---|---|
| silver de um mês | 5 GB |
| gold | 10 GB |
| demais | 1 GB |

**A execução sai com código 1 quando:**
- algum mês falha;
- o log não é gravado;
- o gold ou o consumo falha.

| Opção | Efeito |
|---|---|
| `--skip-bigquery` | só TLC → GCS |
| `--skip-transform` | bronze e catálogo, sem silver nem gold |
| `--gold-completo` | no fim, reconstrói o gold inteiro em vez de trocar só os meses carregados (1ª montagem, ou mudança de regra ou de schema). Não combina com os `--skip-*` |
| `--skip-gold` | tudo, menos o gold e o consumo (usado no backfill, para estimar o gold com `--dry_run` antes de montar) |
| `--dry-run` | só lista as etapas, sem rede nem GCP |

```bash
export GCP_PROJECT_ID=lab-da-academy GCS_BUCKET=diego-nyc-taxi BQ_LOCATION=us-central1 \
  BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver BQ_DATASET_GOLD=diego_gold
python -m ingestion.bigquery_load --semear-catalogo          # uma vez, depois dos DDLs
python -m ingestion.main --start 2022-01 --end 2022-01 --dry-run
python -m ingestion.main --start 2022-01 --end 2022-01
```

**Pré-requisitos:**
- os DDLs aplicados (abaixo) e o catálogo semeado;
- `roles/bigquery.jobUser` **no projeto**. Um papel concedido no dataset não dá `bigquery.jobs.create`;
- o bucket na mesma região do dataset (`us-central1`), senão o load job falha.

## Como aplicar os DDLs (bronze e silver)

É preciso ter `roles/bigquery.jobUser` no projeto. Os DDLs usam `CREATE TABLE IF NOT EXISTS`, então podem ser rodados de novo sem problema.

```bash
export GCP_PROJECT_ID=lab-da-academy BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver
for f in transformations/ddl/bronze/*.sql transformations/ddl/silver/*.sql; do
  echo "== $f"
  python -m ingestion.sql "$f" | bq query --use_legacy_sql=false --location=us-central1 || break
done
```
