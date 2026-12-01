-- Q2 direto na silver (referência para o teste do gold; mesma pergunta de ../q2_um_dia.sql).
-- Lê os mesmos meses que o gold (período da entrega, ingestion/parametros_gold.py).
SELECT
  COUNT(*) AS corridas,
  SUM(total_amount) AS soma_total_amount,
  AVG(trip_distance) AS media_trip_distance
FROM `${project}.${silver}.yellow_trips`
WHERE mes_referencia BETWEEN DATE '${gold_mes_inicio}' AND DATE '${gold_mes_fim}'
  AND DATE(pickup_datetime) = DATE '2022-01-15';
