# Diferenças de schema: NYC Yellow Taxi

Arquivo gerado por `ingestion/schema_catalog.py`; não editar à mão.

- Última execução: `python -m ingestion.schema_catalog --start 2011-01 --end 2026-09 --out docs/schema` em 2026-12-01 17:01 UTC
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

## Meses indisponíveis e falhas (última execução)

Nenhum.
