# Silver: `diego_silver.yellow_trips`

Tabela única com as corridas de todos os meses, num schema padronizado. O DDL fica em
[`transformations/ddl/silver/yellow_trips.sql`](../../transformations/ddl/silver/yellow_trips.sql).

A silver aceita **qualquer mês de 2011-01 em diante, seja qual for o schema** (escopo em [`escopo.md`](escopo.md)). O schema-alvo foi definido a partir do catálogo de schemas ([`catalogo_schemas.csv`](catalogo_schemas.csv)), que encontrou 10 versões entre 2011-01 e 2026-09 (lista em [`diferencas.md`](diferencas.md)). As diferenças entre elas se resumem a:
- **tipos** que mudam (int64, double ou int32);
- **colunas inteiras vazias** em alguns meses (tipo Arrow `null`);
- a **grafia** `Airport_fee`;
- **duas colunas novas**: `cbd_congestion_fee` em 2025-01 e `request_source` em 2026-06.

Todo mês de 2011 em diante tem `PULocationID`/`DOLocationID` preenchidos.

## Mapeamento das colunas

Os tipos de origem são os tipos Arrow lidos do Parquet, no período de 2011-01 a 2026-09.

| Coluna silver | Tipo | Origem (nome na TLC) | Tipos de origem | Observação |
|---|---|---|---|---|
| `mes_referencia` | DATE, obrigatória | – | – | Mês do arquivo (1º dia). Partição mensal. |
| `vendor_id` | INT64 | `VendorID` | int64 até 2023-01; int32 depois | |
| `pickup_datetime` | DATETIME | `tpep_pickup_datetime` | timestamp[us] | Horário local de NY. |
| `dropoff_datetime` | DATETIME | `tpep_dropoff_datetime` | timestamp[us] | Horário local de NY. |
| `passenger_count` | INT64 | `passenger_count` | int64 até 2018-06; double de 2018-07 a 2023-01; int64 depois | `SAFE_CAST` |
| `trip_distance` | FLOAT64 | `trip_distance` | double | Milhas. |
| `ratecode_id` | INT64 | `RatecodeID` | igual a `passenger_count` | `SAFE_CAST` |
| `store_and_fwd_flag` | STRING | `store_and_fwd_flag` | string até 2023-01; large_string depois | `Y`/`N`. |
| `pu_location_id` | INT64 | `PULocationID` | int64 até 2023-01; int32 depois | Cluster. Valores de 1 a 265. |
| `do_location_id` | INT64 | `DOLocationID` | igual a `pu_location_id` | |
| `payment_type` | INT64 | `payment_type` | int64 | |
| `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `total_amount` | FLOAT64 | mesmo nome | double | USD. |
| `improvement_surcharge` | FLOAT64 | `improvement_surcharge` | double; vazia em 2014-08 | USD. |
| `congestion_surcharge` | FLOAT64 | `congestion_surcharge` | double a partir de 2019-01; antes, vazia (tipo `null`) na maior parte dos meses | USD. Em 2011-01, só 1 linha (valor 0) não é nula. |
| `airport_fee` | FLOAT64 | `airport_fee` até 2023-01, `Airport_fee` depois | double a partir de 2020-08 (exceto 2020-10, vazia); antes, vazia, exceto 2011-01 e 2018-01 (quase vazias) | USD. Grafia unificada. |
| `cbd_congestion_fee` | FLOAT64 | `cbd_congestion_fee` | double, a partir de 2025-01 | USD. `NULL` antes de 2025. |
| `pu_borough`, `pu_zone`, `pu_service_zone` | STRING | – | – | Join de `taxi_zone_lookup` por `pu_location_id`. |
| `do_borough`, `do_zone`, `do_service_zone` | STRING | – | – | Join de `taxi_zone_lookup` por `do_location_id`. |
| `schema_version` | STRING, obrigatória | – | – | Versão do arquivo no catálogo. |
| `flag_qualidade` | STRING, obrigatória | – | – | Ver "Flag de qualidade". |
| `carregado_em` | TIMESTAMP, obrigatória | – | – | Momento da gravação na silver (UTC). |

`request_source` (large_string, a partir de 2026-06) **não está no schema-alvo**: fica só no bronze e gera aviso no log (ver abaixo). Só entra na silver depois de mapeada aqui, no DDL e no gerador.

## Como o SQL de cada mês tolera o schema

O SQL de cada mês é gerado em Python a partir do catálogo (`ingestion/silver_sql.py`), e não escrito à mão.

**Casamento de nomes.** Cada nome de coluna do Parquet é normalizado (minúsculas, sem `_` e sem outros símbolos: `Airport_fee` e `airport_fee` viram `airportfee`) e procurado no dicionário `SINONIMOS`. O dicionário encontra cada coluna da silver:
- pelo nome na própria silver (`vendor_id`);
- pelo nome na TLC (`VendorID`);
- pelos sinônimos explícitos.

De 2011-01 a 2026-09, nenhum sinônimo explícito foi necessário. Regra: um sinônimo só entra com evidência no catálogo. Os de 2009–2010 estão em [`escopo.md`](escopo.md). Um teste garante que nenhum nome leva a duas colunas.

**Decisão para cada coluna do mês:**

| Situação | Na silver | Em `log_execucoes.avisos` |
|---|---|---|
| Coluna conhecida, tipo conversível | `SAFE_CAST(coluna AS tipo_alvo)`: valor inválido vira `NULL` | – |
| Coluna conhecida, vazia no mês (tipo Arrow `null` no arquivo da TLC; `INT64` toda `NULL` no bronze) ou ausente | `NULL` | – |
| Coluna conhecida, tipo que o BigQuery não converte (ex.: INT64 → DATETIME) | `NULL` | `TIPO_INCOMPATIVEL: ...` |
| Coluna desconhecida (fora do dicionário) | não entra; fica só no bronze | `COLUNA_DESCONHECIDA: ...` |
| Duas colunas do mês na mesma coluna da silver (ex.: `airport_fee` e `Airport_fee` juntas) | – | o mês falha com mensagem clara; os outros meses seguem |

- **Por que conferir o tipo antes do `SAFE_CAST`:** o `SAFE_CAST` só protege contra *valores* inválidos. Um *par de tipos* que o BigQuery não converte é erro de compilação, e o mês inteiro falharia. Por isso, o gerador traduz o tipo Arrow para o tipo da coluna no bronze (`tipo_bigquery`) e consulta a tabela de conversões permitidas (`CONVERSOES`). Um tipo Arrow que o gerador não conhece conta como incompatível.
- **Aviso não é falha:** o mês fica com `status = 'SUCESSO'` e o aviso também sai como WARNING no log do job.
- **Coluna ausente não gera aviso:** é normal em meses antigos (ex.: `cbd_congestion_fee` antes de 2025), e a `flag_qualidade` já acusa a falta de uma coluna essencial (local, horário, distância).

**Idempotência e zonas:**
- O SQL apaga a partição do mês e insere de novo numa transação, com `ROLLBACK` em caso de erro. Rodar de novo não duplica.
- As zonas vêm de `taxi_zone_lookup` do bronze, com os nomes do CSV da TLC (`LocationID`, `Borough`, `Zone`, `service_zone`). O gerador deduplica por `LocationID`, para que a silver tenha sempre o mesmo número de linhas que o bronze.

**Testes:**
- O mapeamento do gerador bate com o DDL (nomes, tipos e ordem).
- Teste de referência do catálogo real: entre 2011-01 e 2026-09, a única coluna desconhecida é `request_source` (a partir de 2026-06), não há tipo incompatível e só faltam as colunas que vêm vazias. Um drift novo quebra esse teste quando o catálogo for atualizado.

Para ver o SQL de um mês (com os placeholders trocados pelas variáveis de ambiente):

```bash
GCP_PROJECT_ID=lab-da-academy BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver \
  python -m ingestion.silver_sql --mes 2024-01
```

## Decisões

- **Nomes:** os nomes ficam em `snake_case`, sem o prefixo `tpep_`, e `airport_fee`/`Airport_fee` viram uma coluna só.
- **Inteiros em INT64:** o BigQuery só tem INT64. De 2018-07 a 2023-01, `passenger_count` e `RatecodeID` vêm como double. Com `SAFE_CAST`, um valor inválido vira `NULL` em vez de quebrar a carga.
- **Data e hora em DATETIME:** a TLC registra o horário local de Nova York, e o Parquet não traz fuso. Com DATETIME, nem consultas nem o Looker Studio aplicam conversão de fuso. `SAFE_CAST(coluna AS DATETIME)` preserva o horário registrado, venha o bronze como TIMESTAMP (lido como UTC) ou como DATETIME.
- **Valores em FLOAT64:** é o mesmo tipo da origem. NUMERIC dobraria o espaço dessas 10 colunas (16 bytes em vez de 8) sem ganhar precisão, porque a origem já é double. Quando o gold precisar de soma exata, usa `SUM(CAST(total_amount AS NUMERIC))` ou `ROUND`.
- **Taxas que não existiam no mês ficam `NULL`,** não 0 (ex.: `congestion_surcharge` antes de 2019). Somas no gold ignoram `NULL`; para médias por corrida, use `COALESCE(..., 0)` só quando fizer sentido.
- **Zonas desnormalizadas:** a silver já traz distrito, zona e área de serviço, o que simplifica o gold e o Looker Studio.
- **Partição pelo mês do arquivo,** e não pela data da corrida. Uma corrida fora do mês fica na partição do seu arquivo, com `FORA_DO_MES`. Assim, a carga idempotente (`DELETE ... WHERE mes_referencia = @mes` + `INSERT`) mexe numa partição só.
- **Cluster por `pu_location_id`:** acelera filtros e agregações por zona de embarque.
- **Sem expiração:** o `CREATE` declara `expiration_timestamp = NULL` e `partition_expiration_days = NULL`, e o `ALTER` seguinte remove de novo, caso o dataset ainda tenha o padrão de 60 dias. Depois de criar, conferir com `bq show` (ver "Como aplicar").
- **Evolução:** o `CREATE TABLE IF NOT EXISTS` não altera uma tabela que já existe. Por isso, uma coluna nova entra no `CREATE` e também num `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` no mesmo arquivo (foi o caso de `cbd_congestion_fee`), mais o mapeamento no gerador e nesta página. Numa tabela já existente, a coluna nova fica no fim; o `INSERT` usa nomes, então a posição não importa.

## Flag de qualidade

A silver não descarta linhas. `flag_qualidade` guarda `OK` ou o primeiro problema técnico encontrado, e alimenta `linhas_descartadas` no log de execução.

O gold **não usa** a `flag_qualidade`: as consultas do dashboard usam todas as corridas e aplicam a regra de corrida válida, que é outra ([`gold_agg_corridas_dia.md`](gold_agg_corridas_dia.md#regra-de-corrida-válida)).

As flags são avaliadas nesta ordem, e a primeira que valer é a gravada:

| Ordem | Valor | Condição |
|---|---|---|
| 1 | `SEM_LOCATION_ID` | `pu_location_id` ou `do_location_id` nulo |
| 2 | `FORA_DO_MES` | `pickup_datetime` nulo ou fora de `[1º dia do mês, 1º dia do mês seguinte)` |
| 3 | `DROPOFF_ANTES_PICKUP` | `dropoff_datetime` nulo ou anterior ao `pickup_datetime` |
| 4 | `DISTANCIA_ZERO` | `trip_distance` nulo ou `<= 0` |
| 5 | `VALOR_NEGATIVO` | alguma das 10 colunas em USD `< 0` |
| – | `OK` | nenhuma das anteriores |

- **Por que essa ordem:** primeiro vêm os problemas que impedem situar a corrida no espaço e no tempo, depois os de medida.
- **Nulos:** nas colunas de local, tempo e distância, nulo conta como problema. Nos valores em USD, não conta, porque uma taxa ausente no mês vira `NULL` e isso é normal.
- **`SEM_LOCATION_ID`** é uma rede de segurança: todo mês de 2011 em diante tem LocationID. A flag pegaria um mês futuro (ou 2009–2010, numa evolução) sem essas colunas.

## Tamanho estimado

- O backfill da entrega, 2022-01..2022-12, soma **39.656.098 linhas**, todas na versão `v7` do catálogo.
- Cada linha deve ocupar uns 270 bytes lógicos: 20 colunas de origem, mais o texto das 6 colunas de zona, mais as colunas de controle.
- Isso dá cerca de **11 GB na silver**. O bronze deve ficar em torno de 6 GB.
- O armazenamento ativo custa uns US$ 0,02/GB por mês, ou seja, uns US$ 0,35/mês pelos dois.
- Uma leitura completa da silver custaria uns US$ 0,07. O gold lê só as colunas que usa.
- **Demonstrações opcionais:** 2011-01 (13,5 milhões de linhas) e 2026-06 (3,8 milhões) somariam uns 5 GB na silver e 3 GB no bronze. Elas também entram no gold, e o filtro de período do dashboard (padrão 2022) as separa.
- **Fora da entrega:** carregar tudo de 2011-01 a 2026-09 (1,52 bilhão de linhas) daria uns 400 GB na silver e 230 GB no bronze, uns US$ 12/mês de armazenamento e US$ 2,50 por leitura completa da silver.
- **Atenção:** se o projeto estiver no modo sandbox (sem faturamento, limite de 10 GB), o backfill da entrega não cabe.

## Como aplicar

É preciso ter `roles/bigquery.jobUser` no projeto. O comando que aplica todos os DDLs (bronze e silver) está em [`bronze.md`](bronze.md#como-aplicar-os-ddls-bronze-e-silver). Ele é idempotente: numa tabela que já existe, só acrescenta as colunas novas. Depois, conferir a tabela:

```bash
bq show --format=prettyjson lab-da-academy:diego_silver.yellow_trips | grep -iE 'expiration|timePartitioning|clustering' -A2
```
