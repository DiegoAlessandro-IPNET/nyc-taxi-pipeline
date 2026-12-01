# Escopo de dados: Yellow Taxi de 2011 em diante

O pipeline aceita **qualquer mês de 2011-01 em diante**, seja qual for o schema do arquivo. Os meses de 2009 e 2010 são recusados com mensagem clara e ficam como evolução futura.

| Onde | O que acontece com um mês anterior a 2011-01 |
|---|---|
| `python -m ingestion.main` | Erro de argumento (código 2) antes de qualquer download. Um intervalo misto, como `--start 2010-12 --end 2011-02`, também é recusado, para não ser cortado em silêncio. |
| `python -m ingestion.silver_sql` / `gerar_sql_silver` | Recusa o mês (segunda barreira). |
| `python -m ingestion.schema_catalog` | Cataloga normalmente, com um aviso no log. É a ferramenta de diagnóstico, que só lê rodapés, e foi com ela que os layouts abaixo foram levantados. Use outra pasta em `--out` para não misturar com `docs/schema/`. |

O limite fica em `PRIMEIRO_MES_SUPORTADO` (`ingestion/meses.py`).

## Por que 2011

O catálogo de schemas (`docs/schema/catalogo_schemas.csv`) mostra que **todos os Parquet de 2011-01 em diante usam os nomes atuais** (`VendorID`, `tpep_pickup_datetime`, `PULocationID`, `DOLocationID`...). Neles, `PULocationID` e `DOLocationID` vêm preenchidos, com valores de 1 a 265 e sem nulos (conferido nos rodapés de 2011-01 e 2015-06). Entre 2011 e hoje, o drift se resume a tipos (int64/double/int32), colunas inteiras vazias em alguns meses, a grafia `Airport_fee` e colunas novas, e a silver trata tudo isso (ver [`silver_yellow_trips.md`](silver_yellow_trips.md)).

Os arquivos de 2009 e 2010 têm outro layout (catálogo lido em 01/12/2026, guardado fora de `docs/schema/`):

| Layout | Meses | Linhas | Colunas |
|---|---|---:|---|
| 2009 | 2009-01..2009-12 | 170.896.055 | `vendor_name`, `Trip_Pickup_DateTime`, `Trip_Dropoff_DateTime`, `Passenger_Count`, `Trip_Distance`, `Start_Lon`, `Start_Lat`, `Rate_Code`, `store_and_forward`, `End_Lon`, `End_Lat`, `Payment_Type`, `Fare_Amt`, `surcharge`, `mta_tax`, `Tip_Amt`, `Tolls_Amt`, `Total_Amt` |
| 2010 | 2010-01, 2010-04..2010-12 | 144.971.391 | `vendor_id`, `pickup_datetime`, `dropoff_datetime`, `passenger_count`, `trip_distance`, `pickup_longitude`, `pickup_latitude`, `rate_code` (texto), `store_and_fwd_flag`, `dropoff_longitude`, `dropoff_latitude`, `payment_type`, `fare_amount`, `surcharge`, `mta_tax`, `tip_amount`, `tolls_amount`, `total_amount` |
| 2010 (variação) | 2010-02..2010-03 | 24.029.771 | igual ao de 2010, com `rate_code` int64 e uma coluna a mais, `__index_level_0__` (índice do pandas que foi parar no arquivo) |

Diferenças que impedem tratar esses anos só com sinônimos e `SAFE_CAST`:
- **Sem `PULocationID`/`DOLocationID`:** o local vem em latitude/longitude. Sem a zona, a corrida cai em `SEM_LOCATION_ID` na silver e conta como inválida no gold, com falha de origem e de destino.
- **Datas em texto** (`string`), e não `timestamp`.
- **Códigos em texto:** fornecedor (`vendor_name`/`vendor_id`) e forma de pagamento (`Payment_Type`) vêm como texto, e não como os códigos numéricos do dicionário da TLC. `SAFE_CAST` para INT64 daria `NULL`.

## O que a evolução para 2009-2010 exigiria

1. **Sinônimos** no dicionário da silver (`ingestion/silver_sql.py`): `Trip_Pickup_DateTime` → `pickup_datetime`, `Fare_Amt` → `fare_amount`, `Tip_Amt`, `Tolls_Amt`, `Total_Amt`, `Rate_Code`/`rate_code` → `ratecode_id`, `store_and_forward` → `store_and_fwd_flag`, `surcharge` → `extra`.
2. **Tabelas de-para** para fornecedor e forma de pagamento (texto → código da TLC), em vez de `SAFE_CAST`.
3. **Zona a partir de lat/lon:** join espacial com os polígonos das zonas da TLC (shapefile `taxi_zones`) usando `ST_CONTAINS` do BigQuery GIS. Coordenadas inválidas (ex.: 0,0) continuariam com `SEM_LOCATION_ID`. É a parte mais cara, tanto em trabalho quanto em processamento.
4. Conferir o formato das datas em texto antes do `SAFE_CAST` para DATETIME.
5. A coluna `__index_level_0__` de 2010-02..03 seria tratada como coluna desconhecida: fica no bronze e gera aviso no log.
