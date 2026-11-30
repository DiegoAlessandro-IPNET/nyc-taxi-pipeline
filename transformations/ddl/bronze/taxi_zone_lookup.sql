-- Bronze: zonas de táxi da TLC (taxi_zone_lookup.csv), com os nomes de coluna do CSV.
--
-- Recarregado a cada execução por load job com WRITE_TRUNCATE e skip_leading_rows = 1,
-- informando o schema lido desta tabela (assim o WRITE_TRUNCATE não troca nomes nem
-- tipos das colunas). A silver faz o join por
-- LocationID (deduplicado no SQL gerado por ingestion/silver_sql.py).
--
-- Placeholders ${project} e ${bronze} trocados por ingestion/sql.py.

CREATE TABLE IF NOT EXISTS `${project}.${bronze}.taxi_zone_lookup` (
  LocationID   INT64  NOT NULL OPTIONS (description = 'Identificador da zona TLC (PULocationID / DOLocationID).'),
  Borough      STRING OPTIONS (description = 'Distrito (Manhattan, Queens...).'),
  Zone         STRING OPTIONS (description = 'Nome da zona.'),
  service_zone STRING OPTIONS (description = 'Área de serviço (Yellow Zone, Boro Zone, Airports, EWR).')
)
OPTIONS (
  description = 'Zonas de táxi da TLC NYC, cópia do taxi_zone_lookup.csv.',
  expiration_timestamp = NULL
);

ALTER TABLE `${project}.${bronze}.taxi_zone_lookup`
SET OPTIONS (expiration_timestamp = NULL);
