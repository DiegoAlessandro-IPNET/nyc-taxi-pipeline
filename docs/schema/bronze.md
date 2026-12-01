# Bronze: `diego_bronze`

O bronze guarda os dados como vieram da TLC, sem corrigir nada, mais as tabelas de controle da ingestão. Os DDLs ficam em [`transformations/ddl/bronze/`](../../transformations/ddl/bronze/).

| Tabela | Criada por | Como é gravada (idempotente) |
|---|---|---|
| `yellow_trips_AAAAMM` | load job do Parquet | `WRITE_TRUNCATE`: rodar de novo substitui a tabela do mês |
| `catalogo_schemas` | DDL | `MERGE` por `mes_referencia` |
| `log_execucoes` | DDL | 1 linha nova por execução e mês |
| `taxi_zone_lookup` | DDL | load job do CSV com `WRITE_TRUNCATE` |

## `yellow_trips_AAAAMM` (uma tabela por mês)

- É uma cópia fiel do Parquet de `gs://diego-nyc-taxi/raw/ano=AAAA/mes=MM/`, no **schema original**: sem renomear nem converter, e sem partição.
- Não tem DDL, porque o schema vem do próprio arquivo. Cada mês pode ter uma versão diferente (ver [`diferencas.md`](diferencas.md)), e por isso há uma tabela por mês.
- Depois de cada load, a ingestão roda `ALTER TABLE ... SET OPTIONS (expiration_timestamp = NULL)`.
- Colunas que a silver não conhece (ex.: `request_source`, a partir de 2026-06) continuam aqui. A silver as ignora e registra um aviso em `log_execucoes.avisos`.
- **Primeira validação pendente:** quase todos os meses de 2011 a 2020 têm colunas inteiras vazias, com tipo Arrow `null` (ex.: `congestion_surcharge` e `airport_fee` em 2015-01). Ainda não sabemos se o load job do BigQuery aceita essas colunas. Quando o `roles/bigquery.jobUser` chegar, o primeiro load é o de **2015-01**, antes de 2011-01 e de qualquer outro mês antigo.
- A silver é gerada a partir daqui por [`ingestion/silver_sql.py`](../../ingestion/silver_sql.py).

## `catalogo_schemas`

1 linha por mês, com os mesmos campos e a mesma ordem de [`catalogo_schemas.csv`](catalogo_schemas.csv). A única diferença é `colunas`, que no BigQuery é `ARRAY<STRUCT<nome, tipo>>` e no CSV é JSON.

`schema_version` só acrescenta: um hash já catalogado mantém a versão, e um hash novo recebe a próxima.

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

## Como aplicar os DDLs (bronze e silver)

É preciso ter `roles/bigquery.jobUser` no projeto. Os DDLs usam `CREATE TABLE IF NOT EXISTS`, então podem ser rodados de novo sem problema.

```bash
export GCP_PROJECT_ID=lab-da-academy BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver
for f in transformations/ddl/bronze/*.sql transformations/ddl/silver/*.sql; do
  echo "== $f"
  python -m ingestion.sql "$f" | bq query --use_legacy_sql=false --location=us-central1 || break
done
```
