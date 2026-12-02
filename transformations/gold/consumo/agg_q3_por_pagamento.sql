-- Consumo (Looker): resposta da Q3, por forma de pagamento. A consulta dentro de `resposta` é
-- a de transformations/queries/q3_por_pagamento.sql, sem mudança (tests/test_consumo.py confere).
-- Uma tabela não guarda a ordem das linhas: `posicao` guarda a ordem pedida.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q3_por_pagamento` (
  posicao            INT64   OPTIONS (description = 'Ordem pedida: 1 = mais corridas. Empate desfeito por payment_type.'),
  payment_type       INT64   OPTIONS (description = 'Código da forma de pagamento (não nulo).'),
  corridas           INT64   OPTIONS (description = 'Número de corridas, válidas ou não.'),
  soma_total_amount  FLOAT64 OPTIONS (description = 'SUM(total_amount), em USD. Inclui estornos (valores negativos).'),
  ticket_medio       FLOAT64 OPTIONS (description = 'AVG(total_amount), em USD.')
)
OPTIONS (
  description = 'Q3: corridas, soma de total_amount e ticket médio por payment_type não nulo, no período do gold. Uma linha por payment_type.',
  expiration_timestamp = NULL
)
AS
WITH
  resposta AS (
    SELECT
      payment_type,
      SUM(corridas) AS corridas,
      SUM(soma_total_amount) AS soma_total_amount,
      SAFE_DIVIDE(SUM(soma_total_amount), SUM(qtd_total_amount)) AS ticket_medio
    FROM `${project}.${gold}.agg_corridas_dia`
    WHERE payment_type IS NOT NULL
    GROUP BY payment_type
    ORDER BY corridas DESC, payment_type
  )
SELECT
  ROW_NUMBER() OVER (ORDER BY corridas DESC, payment_type) AS posicao,
  payment_type,
  corridas,
  soma_total_amount,
  ticket_medio
FROM resposta;
