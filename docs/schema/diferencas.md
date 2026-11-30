# Diferenças de schema: NYC Yellow Taxi

Arquivo gerado por `ingestion/schema_catalog.py`; não editar à mão.

- Última execução: `python -m ingestion.schema_catalog --start 2023-01 --end 2024-12 --out docs/schema` em 2026-11-30 23:15 UTC
- Meses no catálogo: 24 (2023-01..2024-12)

## Versões de schema

Cada versão é um conjunto distinto de nomes e tipos de colunas (sha256 dos pares
`nome:tipo` ordenados; a grafia conta). A numeração só acrescenta: uma versão
nunca é renumerada. As colunas de cada versão estão na coluna `colunas` do
`catalogo_schemas.csv`.

| Versão | Hash | Colunas | Meses | Linhas (soma) |
|---|---|---:|---|---:|
| v1 | `64decafd` | 19 | 2023-01 | 3.066.766 |
| v2 | `b1453966` | 19 | 2023-02..2024-12 | 76.413.180 |

## Meses indisponíveis e falhas (última execução)

Nenhum.
