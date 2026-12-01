-- Q6. Destinos
-- Quais são as 5 zonas de destino com mais corridas? Devolva o nome da zona, o borough e
-- a quantidade. Use todas as corridas, válidas ou não. Deixe de fora os destinos 264 e
-- 265. Ordene da maior quantidade para a menor.
--
-- Agrupa por do_location_id, e não pelo nome: o lookup repete nomes (Corona em 56 e 57;
-- Governor's Island/Ellis Island/Liberty Island em 103, 104 e 105). Empate desfeito pelo ID.
-- Referência direto na silver: silver/q6_destinos.sql.
SELECT
  do_zone AS zona,
  do_borough AS borough,
  SUM(corridas) AS corridas
FROM `${project}.${gold}.agg_corridas_dia`
WHERE do_location_id NOT IN (264, 265)
GROUP BY do_location_id, do_zone, do_borough
ORDER BY corridas DESC, do_location_id
LIMIT 5;
