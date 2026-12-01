# Diferenças de schema: NYC Yellow Taxi

Arquivo gerado por `ingestion/schema_catalog.py`; não editar à mão.

- Última execução: `python -m ingestion.schema_catalog --start 2026-09 --end 2026-09 --out docs/schema` em 2026-12-01 17:02 UTC
- Meses no catálogo: 189 (2011-01..2026-09)

## Versões de schema

Cada versão é um conjunto distinto de nomes e tipos de colunas (sha256 dos pares
`nome:tipo` ordenados; a grafia conta). A numeração só acrescenta: uma versão
nunca é renumerada. As colunas de cada versão estão na coluna `colunas` do
`catalogo_schemas.csv`.

| Versão | Hash | Colunas | Meses | Linhas (soma) |
|---|---|---:|---|---:|
| v1 | `a201c328` | 19 | 2011-01, 2018-01 | 22.225.684 |
| v2 | `2dc9c095` | 19 | 2011-02, 2011-04..2012-11, 2013-01..2013-04, 2013-06..2013-12, 2014-02..2014-07, 2014-09..2017-12, 2018-02..2018-05 | 1.026.642.390 |
| v3 | `0905d282` | 19 | 2011-03, 2012-12, 2013-05, 2014-01, 2018-06 | 68.545.197 |
| v4 | `61e17734` | 19 | 2014-08 | 12.698.743 |
| v5 | `878dd0d5` | 19 | 2018-07..2018-08, 2018-10, 2018-12 | 32.736.378 |
| v6 | `7dd099a6` | 19 | 2018-09, 2018-11, 2019-01..2020-07, 2020-10 | 120.132.878 |
| v7 | `64decafd` | 19 | 2020-08..2020-09, 2020-11..2023-01 | 78.946.373 |
| v8 | `b1453966` | 19 | 2023-02..2024-12 | 76.413.180 |
| v9 | `b3407f4e` | 20 | 2025-01..2026-05 | 67.721.884 |
| v10 | `be5fd42c` | 21 | 2026-06..2026-09 | 14.580.117 |

## Diferenças entre versões

Cada versão comparada com a anterior na numeração, casando as colunas pelo nome
normalizado (minúsculas, sem `_`), como a silver faz. `null (vazia)` é uma coluna
sem nenhum valor no mês (tipo Arrow `null`).

- **v1 → v2:** `congestion_surcharge`: double → null (vazia); `airport_fee`: double → null (vazia)
- **v2 → v3:** `congestion_surcharge`: null (vazia) → double
- **v3 → v4:** `improvement_surcharge`: double → null (vazia); `congestion_surcharge`: double → null (vazia)
- **v4 → v5:** `passenger_count`: int64 → double; `RatecodeID`: int64 → double; `improvement_surcharge`: null (vazia) → double
- **v5 → v6:** `congestion_surcharge`: null (vazia) → double
- **v6 → v7:** `airport_fee`: null (vazia) → double
- **v7 → v8:** `VendorID`: int64 → int32; `passenger_count`: double → int64; `RatecodeID`: double → int64; `store_and_fwd_flag`: string → large_string; `PULocationID`: int64 → int32; `DOLocationID`: int64 → int32; grafia `airport_fee` → `Airport_fee`
- **v8 → v9:** entra `cbd_congestion_fee` (double)
- **v9 → v10:** entra `request_source` (large_string)

## Colunas por período

Uma linha por coluna (nome normalizado), com as grafias e os tipos de cada período.

| Coluna | Grafias | Tipos | Ausente em |
|---|---|---|---|
| `vendorid` | VendorID: 2011-01..2026-09 | int64: 2011-01..2023-01<br>int32: 2023-02..2026-09 | – |
| `tpeppickupdatetime` | tpep_pickup_datetime: 2011-01..2026-09 | timestamp[us]: 2011-01..2026-09 | – |
| `tpepdropoffdatetime` | tpep_dropoff_datetime: 2011-01..2026-09 | timestamp[us]: 2011-01..2026-09 | – |
| `passengercount` | passenger_count: 2011-01..2026-09 | int64: 2011-01..2018-06, 2023-02..2026-09<br>double: 2018-07..2023-01 | – |
| `tripdistance` | trip_distance: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `ratecodeid` | RatecodeID: 2011-01..2026-09 | int64: 2011-01..2018-06, 2023-02..2026-09<br>double: 2018-07..2023-01 | – |
| `storeandfwdflag` | store_and_fwd_flag: 2011-01..2026-09 | string: 2011-01..2023-01<br>large_string: 2023-02..2026-09 | – |
| `pulocationid` | PULocationID: 2011-01..2026-09 | int64: 2011-01..2023-01<br>int32: 2023-02..2026-09 | – |
| `dolocationid` | DOLocationID: 2011-01..2026-09 | int64: 2011-01..2023-01<br>int32: 2023-02..2026-09 | – |
| `paymenttype` | payment_type: 2011-01..2026-09 | int64: 2011-01..2026-09 | – |
| `fareamount` | fare_amount: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `extra` | extra: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `mtatax` | mta_tax: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `tipamount` | tip_amount: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `tollsamount` | tolls_amount: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `improvementsurcharge` | improvement_surcharge: 2011-01..2026-09 | double: 2011-01..2014-07, 2014-09..2026-09<br>null (vazia): 2014-08 | – |
| `totalamount` | total_amount: 2011-01..2026-09 | double: 2011-01..2026-09 | – |
| `congestionsurcharge` | congestion_surcharge: 2011-01..2026-09 | double: 2011-01, 2011-03, 2012-12, 2013-05, 2014-01, 2018-01, 2018-06, 2018-09, 2018-11, 2019-01..2026-09<br>null (vazia): 2011-02, 2011-04..2012-11, 2013-01..2013-04, 2013-06..2013-12, 2014-02..2017-12, 2018-02..2018-05, 2018-07..2018-08, 2018-10, 2018-12 | – |
| `airportfee` | airport_fee: 2011-01..2023-01<br>Airport_fee: 2023-02..2026-09 | double: 2011-01, 2018-01, 2020-08..2020-09, 2020-11..2026-09<br>null (vazia): 2011-02..2017-12, 2018-02..2020-07, 2020-10 | – |
| `cbdcongestionfee` | cbd_congestion_fee: 2025-01..2026-09 | double: 2025-01..2026-09 | 2011-01..2024-12 |
| `requestsource` | request_source: 2026-06..2026-09 | large_string: 2026-06..2026-09 | 2011-01..2026-05 |

## Meses indisponíveis e falhas (última execução)

Nenhum.
