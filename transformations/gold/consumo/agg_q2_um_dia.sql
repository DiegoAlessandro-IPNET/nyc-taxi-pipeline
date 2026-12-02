-- Consumo (Looker): resposta da Q2, um dia. A consulta dentro de `resposta` é a de
-- transformations/queries/q2_um_dia.sql, sem mudança (tests/test_consumo.py confere).
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q2_um_dia` (
  dia                  DATE    OPTIONS (description = 'Dia da pergunta (data do embarque).'),
  corridas             INT64   OPTIONS (description = 'Número de corridas do dia, válidas ou não.'),
  soma_total_amount    FLOAT64 OPTIONS (description = 'SUM(total_amount) do dia, em USD.'),
  media_trip_distance  FLOAT64 OPTIONS (description = 'AVG(trip_distance) do dia, em milhas. Inclui corridas com distância absurda: o enunciado pede todas.')
)
OPTIONS (
  description = 'Q2: corridas, soma de total_amount e média de trip_distance de 15/01/2022, com todas as corridas. Uma linha.',
  expiration_timestamp = NULL
)
AS
WITH
  resposta AS (
    SELECT
      COALESCE(SUM(corridas), 0) AS corridas,
      SUM(soma_total_amount) AS soma_total_amount,
      SAFE_DIVIDE(SUM(soma_trip_distance), SUM(qtd_trip_distance)) AS media_trip_distance
    FROM `${project}.${gold}.agg_corridas_dia`
    WHERE dia = DATE '2022-01-15'
  )
SELECT
  DATE '2022-01-15' AS dia,
  corridas,
  soma_total_amount,
  media_trip_distance
FROM resposta;
