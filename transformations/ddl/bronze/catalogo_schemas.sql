-- Bronze: catálogo de schemas dos Parquet mensais da TLC (1 linha por mês).
--
-- Gravado pela ingestão com MERGE por mes_referencia (rerun não duplica), usando
-- ingestion/schema_catalog.py; os mesmos campos saem em docs/schema/catalogo_schemas.csv.
-- schema_version é "só acrescenta": hash já catalogado mantém a versão, hash novo
-- recebe a próxima; nunca renumera (a silver grava a versão em cada linha).
--
-- Placeholders ${project} e ${bronze} trocados por ingestion/sql.py.

CREATE TABLE IF NOT EXISTS `${project}.${bronze}.catalogo_schemas` (
  mes_referencia  DATE      NOT NULL OPTIONS (description = 'Mês do arquivo (1º dia do mês). Chave do MERGE.'),
  arquivo         STRING    NOT NULL OPTIONS (description = 'Nome do arquivo na TLC, ex.: yellow_tripdata_2024-01.parquet.'),
  linhas_arquivo  INT64     NOT NULL OPTIONS (description = 'Linhas do Parquet, lidas do rodapé.'),
  n_colunas       INT64     NOT NULL OPTIONS (description = 'Quantidade de colunas.'),
  schema_hash     STRING    NOT NULL OPTIONS (description = 'sha256 dos pares nome:tipo ordenados (a grafia conta).'),
  schema_version  STRING    NOT NULL OPTIONS (description = 'v1, v2... por hash distinto, em ordem de descoberta.'),
  colunas         ARRAY<STRUCT<nome STRING, tipo STRING>> OPTIONS (description = 'Colunas na ordem original: nome exatamente como veio e tipo Arrow.'),
  catalogado_em   TIMESTAMP NOT NULL OPTIONS (description = 'Momento da catalogação (UTC).')
)
OPTIONS (
  description = 'Catálogo de schemas dos Parquet mensais Yellow Taxi (TLC NYC): fonte da verdade sobre o drift de schema.',
  expiration_timestamp = NULL
);

ALTER TABLE `${project}.${bronze}.catalogo_schemas`
SET OPTIONS (expiration_timestamp = NULL);
