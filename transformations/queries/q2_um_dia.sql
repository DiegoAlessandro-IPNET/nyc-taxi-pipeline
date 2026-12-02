-- Q2. Um dia
-- No dia 15/01/2022, calcule o número de corridas, a soma de total_amount e a média de
-- trip_distance. Use todas as corridas desse dia, sem a regra de corrida válida.
--
-- Dia = data do embarque (${consulta_dia}). A média é refeita a partir das somas: AVG ignora
-- NULL, por isso divide por qtd_trip_distance, e não por corridas.
-- Referência direto na silver: silver/q2_um_dia.sql.
SELECT
  COALESCE(SUM(corridas), 0) AS corridas,
  SUM(soma_total_amount) AS soma_total_amount,
  SAFE_DIVIDE(SUM(soma_trip_distance), SUM(qtd_trip_distance)) AS media_trip_distance
FROM `${project}.${gold}.agg_q2_um_dia`
WHERE data_referencia = DATE '${consulta_dia}';
