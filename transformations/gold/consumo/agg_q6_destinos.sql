-- Consumo (Looker): resposta da Q6, as 5 zonas de destino com mais corridas. A consulta dentro
-- de `resposta` é a de transformations/queries/q6_destinos.sql, sem mudança
-- (tests/test_consumo.py confere).
-- Uma tabela não guarda a ordem das linhas: `posicao` guarda a ordem pedida. Entre zonas
-- empatadas, a ordem é pelo nome.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q6_destinos` (
  posicao   INT64  OPTIONS (description = 'Ordem pedida: 1 = mais corridas.'),
  zona      STRING OPTIONS (description = 'Nome da zona de destino.'),
  borough   STRING OPTIONS (description = 'Distrito da zona de destino.'),
  corridas  INT64  OPTIONS (description = 'Número de corridas, válidas ou não.')
)
OPTIONS (
  description = 'Q6: as 5 zonas de destino com mais corridas no período do gold, sem 264 e 265. Todas as corridas, válidas ou não.',
  expiration_timestamp = NULL
)
AS
WITH
  resposta AS (
    SELECT
      do_zone AS zona,
      do_borough AS borough,
      SUM(corridas) AS corridas
    FROM `${project}.${gold}.agg_corridas_dia`
    WHERE do_location_id NOT IN (264, 265)
    GROUP BY do_location_id, do_zone, do_borough
    ORDER BY corridas DESC, do_location_id
    LIMIT 5
  )
SELECT
  ROW_NUMBER() OVER (ORDER BY corridas DESC, zona, borough) AS posicao,
  zona,
  borough,
  corridas
FROM resposta;
