-- Consumo (Looker): resposta da Q4, corridas que quebram a regra. A consulta dentro de
-- `resposta` é a de transformations/queries/q4_corridas_invalidas.sql, sem mudança
-- (tests/test_consumo.py confere). A regra está em ingestion/parametros_gold.py.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q4_corridas_invalidas` (
  corridas_invalidas  INT64 OPTIONS (description = 'Corridas que falham pelo menos uma das seis condições (corridas distintas).'),
  falha_distancia     INT64 OPTIONS (description = 'Corridas que falham a condição de distância.'),
  falha_valor         INT64 OPTIONS (description = 'Corridas que falham a condição de valor.'),
  falha_ordem         INT64 OPTIONS (description = 'Corridas que falham a ordem dos horários.'),
  falha_duracao       INT64 OPTIONS (description = 'Corridas que falham a condição de duração.'),
  falha_origem        INT64 OPTIONS (description = 'Corridas que falham a condição de origem.'),
  falha_destino       INT64 OPTIONS (description = 'Corridas que falham a condição de destino.')
)
OPTIONS (
  description = 'Q4: corridas inválidas pela regra do enunciado e falhas de cada condição, no período do gold. Uma linha. Uma corrida entra em cada falha que tiver, então as falhas não somam o total.',
  expiration_timestamp = NULL
)
AS
WITH
  resposta AS (
    SELECT
      COALESCE(SUM(corridas_invalidas), 0) AS corridas_invalidas,
      COALESCE(SUM(falha_distancia), 0) AS falha_distancia,
      COALESCE(SUM(falha_valor), 0) AS falha_valor,
      COALESCE(SUM(falha_ordem), 0) AS falha_ordem,
      COALESCE(SUM(falha_duracao), 0) AS falha_duracao,
      COALESCE(SUM(falha_origem), 0) AS falha_origem,
      COALESCE(SUM(falha_destino), 0) AS falha_destino
    FROM `${project}.${gold}.agg_corridas_dia`
  )
SELECT
  corridas_invalidas,
  falha_distancia,
  falha_valor,
  falha_ordem,
  falha_duracao,
  falha_origem,
  falha_destino
FROM resposta;
