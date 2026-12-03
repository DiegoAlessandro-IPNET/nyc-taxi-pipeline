-- Q4 direto na silver (referência para o teste do gold; mesma pergunta de ../q4_corridas_invalidas.sql).
-- Mesmo período da consulta: meses inteiros, por mes_referencia (consulta_inicio e consulta_fim).
-- As seis condições são as mesmas do gold (tests/test_gold.py confere o texto).
WITH
  falhas AS (
    SELECT
      NOT COALESCE(trip_distance > ${regra_distancia_minima}, FALSE) AS falha_distancia,
      NOT COALESCE(total_amount > ${regra_valor_minimo}, FALSE) AS falha_valor,
      NOT COALESCE(dropoff_datetime > pickup_datetime, FALSE) AS falha_ordem,
      NOT COALESCE(dropoff_datetime BETWEEN DATETIME_ADD(pickup_datetime, INTERVAL ${regra_duracao_min_segundos} SECOND) AND DATETIME_ADD(pickup_datetime, INTERVAL ${regra_duracao_max_segundos} SECOND), FALSE) AS falha_duracao,
      NOT COALESCE(pu_location_id BETWEEN ${regra_location_id_min} AND ${regra_location_id_max}, FALSE) AS falha_origem,
      NOT COALESCE(do_location_id BETWEEN ${regra_location_id_min} AND ${regra_location_id_max}, FALSE) AS falha_destino
    FROM `${project}.${silver}.yellow_trips`
    WHERE mes_referencia BETWEEN DATE '${consulta_inicio}' AND DATE '${consulta_fim}'
  )
SELECT
  COUNTIF(falha_distancia OR falha_valor OR falha_ordem OR falha_duracao OR falha_origem OR falha_destino) AS corridas_invalidas,
  COUNTIF(falha_distancia) AS falha_distancia,
  COUNTIF(falha_valor) AS falha_valor,
  COUNTIF(falha_ordem) AS falha_ordem,
  COUNTIF(falha_duracao) AS falha_duracao,
  COUNTIF(falha_origem) AS falha_origem,
  COUNTIF(falha_destino) AS falha_destino
FROM falhas;
