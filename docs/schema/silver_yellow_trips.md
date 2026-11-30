# Silver: `diego_silver.yellow_trips`

Tabela única com as corridas de todos os meses, num schema padronizado. O DDL fica em
[`transformations/ddl/silver/yellow_trips.sql`](../../transformations/ddl/silver/yellow_trips.sql).
O schema-alvo foi definido a partir do catálogo de schemas ([`catalogo_schemas.csv`](catalogo_schemas.csv)),
que encontrou duas versões entre 2023-01 e 2024-12:

| Versão | Meses |
|---|---|
| v1 | 2023-01 |
| v2 | 2023-02 a 2024-12 |

## Mapeamento das colunas

Os tipos de origem são os tipos Arrow lidos do Parquet.

| Coluna silver | Tipo | Origem v1 | Origem v2 | Observação |
|---|---|---|---|---|
| `mes_referencia` | DATE, obrigatória | – | – | Mês do arquivo (1º dia). Partição mensal. |
| `vendor_id` | INT64 | `VendorID` int64 | `VendorID` int32 | |
| `pickup_datetime` | DATETIME | `tpep_pickup_datetime` timestamp[us] | igual | Horário local de NY. |
| `dropoff_datetime` | DATETIME | `tpep_dropoff_datetime` timestamp[us] | igual | Horário local de NY. |
| `passenger_count` | INT64 | double | int64 | v1 convertido com `SAFE_CAST`. |
| `trip_distance` | FLOAT64 | double | double | Milhas. |
| `ratecode_id` | INT64 | `RatecodeID` double | `RatecodeID` int64 | v1 convertido com `SAFE_CAST`. |
| `store_and_fwd_flag` | STRING | string | large_string | `Y`/`N`. |
| `pu_location_id` | INT64 | `PULocationID` int64 | `PULocationID` int32 | Cluster. |
| `do_location_id` | INT64 | `DOLocationID` int64 | `DOLocationID` int32 | |
| `payment_type` | INT64 | int64 | int64 | |
| `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge` | FLOAT64 | double | double | USD. |
| `airport_fee` | FLOAT64 | `airport_fee` double | `Airport_fee` double | Grafia unificada. |
| `pu_borough`, `pu_zone`, `pu_service_zone` | STRING | – | – | Join de `taxi_zone_lookup` por `pu_location_id`. |
| `do_borough`, `do_zone`, `do_service_zone` | STRING | – | – | Join de `taxi_zone_lookup` por `do_location_id`. |
| `schema_version` | STRING, obrigatória | – | – | Versão do arquivo no catálogo. |
| `flag_qualidade` | STRING, obrigatória | – | – | Ver "Flag de qualidade". |
| `carregado_em` | TIMESTAMP, obrigatória | – | – | Momento da gravação na silver (UTC). |

O SQL de cada mês é gerado em Python a partir do catálogo (`ingestion/silver_sql.py`):
- o gerador casa os nomes de origem sem diferenciar maiúsculas (dois nomes que só diferem na grafia no mesmo mês dão erro);
- coluna ausente no mês, ou sem dados (tipo Arrow `null`), vira `NULL`;
- coluna de origem que não está no mapeamento é ignorada (fica registrada no catálogo e aparece no cabeçalho do SQL gerado);
- o SQL apaga a partição do mês e insere de novo numa transação, com `ROLLBACK` em caso de erro, então rodar de novo não duplica;
- as zonas vêm de `taxi_zone_lookup` do bronze, com os nomes do CSV da TLC (`LocationID`, `Borough`, `Zone`, `service_zone`). O gerador deduplica por `LocationID`, para que a silver tenha sempre o mesmo número de linhas que o bronze.

Um teste garante que o mapeamento do gerador bate com o DDL (nomes, tipos e ordem) e que todas as colunas do catálogo real são mapeadas.

Para ver o SQL de um mês (com os placeholders trocados pelas variáveis de ambiente):

```bash
GCP_PROJECT_ID=lab-da-academy BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver \
  python -m ingestion.silver_sql --mes 2024-01
```

## Decisões

- **Nomes:** os nomes ficam em `snake_case`, sem o prefixo `tpep_`, e `airport_fee`/`Airport_fee` viram uma coluna só.
- **Inteiros em INT64:** o BigQuery só tem INT64. Em 2023-01, `passenger_count` e `RatecodeID` vêm como double. Com `SAFE_CAST`, um valor inválido vira `NULL` em vez de quebrar a carga.
- **Data e hora em DATETIME:** a TLC registra o horário local de Nova York, e o Parquet não traz fuso. Com DATETIME, nem consultas nem o Looker Studio aplicam conversão de fuso. `SAFE_CAST(coluna AS DATETIME)` preserva o horário registrado, venha o bronze como TIMESTAMP (lido como UTC) ou como DATETIME.
- **Valores em FLOAT64:** é o mesmo tipo da origem. NUMERIC dobraria o espaço dessas 9 colunas (16 bytes em vez de 8) sem ganhar precisão, porque a origem já é double. Quando o gold precisar de soma exata, usa `SUM(CAST(total_amount AS NUMERIC))` ou `ROUND`.
- **Zonas desnormalizadas:** a silver já traz distrito, zona e área de serviço, o que simplifica o gold e o Looker Studio.
- **Partição pelo mês do arquivo,** e não pela data da corrida. Uma corrida fora do mês fica na partição do seu arquivo, com `FORA_DO_MES`. Assim, a carga idempotente (`DELETE ... WHERE mes_referencia = @mes` + `INSERT`) mexe numa partição só.
- **Cluster por `pu_location_id`:** acelera filtros e agregações por zona de embarque.
- **Sem expiração:** o `CREATE` declara `expiration_timestamp = NULL` e `partition_expiration_days = NULL`, e o `ALTER` seguinte remove de novo, caso o dataset ainda tenha o padrão de 60 dias. Depois de criar, conferir com `bq show` (ver "Como aplicar").
- **Evolução:** o `CREATE TABLE IF NOT EXISTS` não altera uma tabela que já existe. Coluna nova (ex.: `cbd_congestion_fee`, de 2025) entra com `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` no mesmo arquivo, mais o mapeamento no gerador e nesta página.

## Flag de qualidade

A silver não descarta linhas. `flag_qualidade` guarda `OK` ou o primeiro problema encontrado, e o gold usa só `OK`.

As flags são avaliadas nesta ordem, e a primeira que valer é a gravada:

| Ordem | Valor | Condição |
|---|---|---|
| 1 | `SEM_LOCATION_ID` | `pu_location_id` ou `do_location_id` nulo |
| 2 | `FORA_DO_MES` | `pickup_datetime` nulo ou fora de `[1º dia do mês, 1º dia do mês seguinte)` |
| 3 | `DROPOFF_ANTES_PICKUP` | `dropoff_datetime` nulo ou anterior ao `pickup_datetime` |
| 4 | `DISTANCIA_ZERO` | `trip_distance` nulo ou `<= 0` |
| 5 | `VALOR_NEGATIVO` | alguma das 9 colunas em USD `< 0` |
| – | `OK` | nenhuma das anteriores |

- **Por que essa ordem:** primeiro vêm os problemas que impedem situar a corrida no espaço e no tempo, depois os de medida.
- **Nulos:** nas colunas de local, tempo e distância, nulo conta como problema. Nos valores em USD, não conta, porque uma taxa ausente no mês vira `NULL` e isso é normal.

## Tamanho estimado

- O catálogo soma 79,5 milhões de linhas.
- Cada linha deve ocupar uns 260 bytes lógicos: 19 colunas de origem, mais o texto das 6 colunas de zona, mais as colunas de controle.
- Isso dá cerca de **21 GB na silver**. O bronze deve ficar em torno de 12 GB.
- O armazenamento ativo custa uns US$ 0,02/GB por mês.
- Uma leitura completa da silver custaria uns US$ 0,13. As consultas do gold leem só as colunas que usam.
- **Atenção:** se o projeto estiver no modo sandbox (sem faturamento, limite de 10 GB), os 24 meses não cabem.

## Como aplicar

Requer `roles/bigquery.jobUser` no projeto e, antes, remover a expiração padrão do dataset (ver CLAUDE.md, "Expiração de tabelas").

```bash
export GCP_PROJECT_ID=lab-da-academy BQ_DATASET_SILVER=diego_silver
python -m ingestion.sql transformations/ddl/silver/yellow_trips.sql \
  | bq query --use_legacy_sql=false --location=us-central1
bq show --format=prettyjson lab-da-academy:diego_silver.yellow_trips | grep -iE 'expiration'   # não deve listar nada
```
