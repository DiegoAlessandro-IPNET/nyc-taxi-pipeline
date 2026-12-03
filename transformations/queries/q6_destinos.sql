-- Q6. Destinos
-- Quais são as 5 zonas de destino com mais corridas? Devolva o nome da zona, o borough e
-- a quantidade. Use todas as corridas, válidas ou não. Deixe de fora os destinos 264 e
-- 265. Ordene da maior quantidade para a menor.
--
-- Lê a tabela de consumo com o período de consulta_* (padrão: o da apresentação), como o Looker.
-- Agrupa por do_location_id, e não pelo nome: o lookup repete nomes (Corona em 56 e 57;
-- Governor's Island/Ellis Island/Liberty Island em 103, 104 e 105). Empate desfeito pelo ID.
-- Referência direto na silver: silver/q6_destinos.sql.
SELECT
  zona,
  borough,
  SUM(corridas) AS corridas
FROM `${project}.${gold}.agg_q6_destinos`
WHERE data_referencia BETWEEN DATE '${consulta_inicio}' AND DATE '${consulta_fim}'
GROUP BY do_location_id, zona, borough
ORDER BY corridas DESC, do_location_id
LIMIT 5;
