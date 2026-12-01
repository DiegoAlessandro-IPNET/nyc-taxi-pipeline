-- Q6 direto na silver (referência para o teste do gold; mesma pergunta de ../q6_destinos.sql).
-- Lê os mesmos meses que o gold (período da entrega, ingestion/parametros_gold.py).
SELECT
  do_zone AS zona,
  do_borough AS borough,
  COUNT(*) AS corridas
FROM `${project}.${silver}.yellow_trips`
WHERE mes_referencia BETWEEN DATE '${gold_mes_inicio}' AND DATE '${gold_mes_fim}'
  AND do_location_id NOT IN (264, 265)
GROUP BY do_location_id, do_zone, do_borough
ORDER BY corridas DESC, do_location_id
LIMIT 5;
