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
- A silver é gerada a partir daqui por [`ingestion/silver_sql.py`](../../ingestion/silver_sql.py).

## `catalogo_schemas`

1 linha por mês, com os mesmos campos e a mesma ordem de [`catalogo_schemas.csv`](catalogo_schemas.csv). A única diferença é `colunas`, que no BigQuery é `ARRAY<STRUCT<nome, tipo>>` e no CSV é JSON.

`schema_version` só acrescenta: um hash já catalogado mantém a versão, e um hash novo recebe a próxima.

## `log_execucoes`

| Coluna | Conteúdo |
|---|---|
| `execucao_id` | O mesmo para todos os meses de uma execução |
| `mes_referencia`, `inicio`, `fim` | Mês processado e duração |
| `status` | `SUCESSO`, `FALHA` ou `INDISPONIVEL` (mês ainda não publicado: a CDN responde 403). Diante de um 403, a ingestão confere o `taxi_zone_lookup.csv`, que sempre existe: se ele também falhar, a CDN está bloqueando o IP por excesso de requisições, e o mês fica como `FALHA` (`OrigemBloqueada`), não como `INDISPONIVEL` |
| `linhas_arquivo`, `linhas_bronze`, `linhas_silver` | Contagens em cada etapa; devem ser iguais num mês com sucesso |
| `linhas_descartadas` | Linhas do mês na silver com `flag_qualidade` diferente de `OK` (ficam fora do gold) |
| `mensagem_erro` | Preenchida quando `status = 'FALHA'` |

O log é gravado também quando o mês falha.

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
