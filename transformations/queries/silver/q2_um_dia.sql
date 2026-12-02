-- Q2 direto na silver (referência para o teste do gold; mesma pergunta de ../q2_um_dia.sql).
-- Lê só o arquivo do mês do dia, como data_referencia nas tabelas de consumo.
SELECT
  COUNT(*) AS corridas,
  SUM(total_amount) AS soma_total_amount,
  AVG(trip_distance) AS media_trip_distance
FROM `${project}.${silver}.yellow_trips`
WHERE mes_referencia = DATE_TRUNC(DATE '${consulta_dia}', MONTH)
  AND DATE(pickup_datetime) = DATE '${consulta_dia}';
