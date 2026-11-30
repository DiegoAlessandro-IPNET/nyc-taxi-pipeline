-- Silver: tabela única e padronizada com as corridas de todos os meses.
--
-- Schema-alvo definido a partir do catálogo de schemas (docs/schema/catalogo_schemas.csv).
-- Mapeamento coluna a coluna e decisões: docs/schema/silver_yellow_trips.md.
--
-- Placeholders ${project} e ${silver} são substituídos por ingestion/sql.py
-- (string.Template; um cifrão literal no SQL precisa ser escrito como $$).
--
-- Idempotente: CREATE TABLE IF NOT EXISTS não altera uma tabela já criada.
-- Coluna nova no futuro: acrescentar aqui um ALTER TABLE ... ADD COLUMN IF NOT EXISTS
-- e atualizar a documentação.

CREATE TABLE IF NOT EXISTS `${project}.${silver}.yellow_trips` (
  mes_referencia        DATE      NOT NULL OPTIONS (description = 'Mês do arquivo de origem (1º dia do mês). Coluna de partição.'),

  -- corrida
  vendor_id             INT64     OPTIONS (description = 'Origem: VendorID. Código do fornecedor do registro (dicionário de dados da TLC).'),
  pickup_datetime       DATETIME  OPTIONS (description = 'Origem: tpep_pickup_datetime. Horário local de NY, sem fuso.'),
  dropoff_datetime      DATETIME  OPTIONS (description = 'Origem: tpep_dropoff_datetime. Horário local de NY, sem fuso.'),
  passenger_count       INT64     OPTIONS (description = 'Origem: passenger_count (double em 2023-01, int64 depois).'),
  trip_distance         FLOAT64   OPTIONS (description = 'Origem: trip_distance. Distância em milhas.'),
  ratecode_id           INT64     OPTIONS (description = 'Origem: RatecodeID (double em 2023-01, int64 depois). Tarifa final da corrida.'),
  store_and_fwd_flag    STRING    OPTIONS (description = 'Origem: store_and_fwd_flag. Y = registro guardado no veículo e enviado depois; N = enviado na hora.'),
  pu_location_id        INT64     OPTIONS (description = 'Origem: PULocationID. Zona TLC de embarque. Coluna de cluster.'),
  do_location_id        INT64     OPTIONS (description = 'Origem: DOLocationID. Zona TLC de desembarque.'),
  payment_type          INT64     OPTIONS (description = 'Origem: payment_type. Código da forma de pagamento.'),

  -- valores em USD
  fare_amount           FLOAT64   OPTIONS (description = 'Origem: fare_amount. Tarifa por tempo e distância (USD).'),
  extra                 FLOAT64   OPTIONS (description = 'Origem: extra. Adicionais diversos (USD).'),
  mta_tax               FLOAT64   OPTIONS (description = 'Origem: mta_tax (USD).'),
  tip_amount            FLOAT64   OPTIONS (description = 'Origem: tip_amount. Gorjeta paga no cartão (USD).'),
  tolls_amount          FLOAT64   OPTIONS (description = 'Origem: tolls_amount. Pedágios (USD).'),
  improvement_surcharge FLOAT64   OPTIONS (description = 'Origem: improvement_surcharge (USD).'),
  total_amount          FLOAT64   OPTIONS (description = 'Origem: total_amount. Total cobrado, sem gorjeta em dinheiro (USD).'),
  congestion_surcharge  FLOAT64   OPTIONS (description = 'Origem: congestion_surcharge (USD).'),
  airport_fee           FLOAT64   OPTIONS (description = 'Origem: airport_fee (2023-01) ou Airport_fee (2023-02 em diante). Taxa de aeroporto (USD).'),

  -- zonas (join com taxi_zone_lookup do bronze)
  pu_borough            STRING    OPTIONS (description = 'Distrito da zona de embarque.'),
  pu_zone               STRING    OPTIONS (description = 'Nome da zona de embarque.'),
  pu_service_zone       STRING    OPTIONS (description = 'Área de serviço da zona de embarque (Yellow Zone, Boro Zone, Airports, EWR).'),
  do_borough            STRING    OPTIONS (description = 'Distrito da zona de desembarque.'),
  do_zone               STRING    OPTIONS (description = 'Nome da zona de desembarque.'),
  do_service_zone       STRING    OPTIONS (description = 'Área de serviço da zona de desembarque.'),

  -- controle
  schema_version        STRING    NOT NULL OPTIONS (description = 'Versão do schema do arquivo de origem (bronze.catalogo_schemas).'),
  flag_qualidade        STRING    NOT NULL OPTIONS (description = 'OK ou o primeiro problema encontrado: DISTANCIA_ZERO, VALOR_NEGATIVO, FORA_DO_MES, DROPOFF_ANTES_PICKUP, SEM_LOCATION_ID. O gold usa só OK.'),
  carregado_em          TIMESTAMP NOT NULL OPTIONS (description = 'Momento em que a linha foi gravada na silver (UTC).')
)
PARTITION BY DATE_TRUNC(mes_referencia, MONTH)
CLUSTER BY pu_location_id
OPTIONS (
  description = 'Corridas Yellow Taxi (TLC NYC) padronizadas: todos os meses num schema único, com zonas e flag de qualidade. Não descarta linhas; o gold filtra flag_qualidade = OK.',
  expiration_timestamp = NULL,
  partition_expiration_days = NULL
);

-- Se o dataset ainda tiver expiração padrão, o CREATE acima pode herdá-la:
-- o ALTER remove explicitamente (conferir depois com bq show).
ALTER TABLE `${project}.${silver}.yellow_trips`
SET OPTIONS (expiration_timestamp = NULL, partition_expiration_days = NULL);
