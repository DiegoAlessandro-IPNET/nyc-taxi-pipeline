-- Q3 direto na silver (referência para o teste do gold; mesma pergunta de ../q3_por_pagamento.sql).
-- Lê os mesmos meses que o gold (período da entrega, ingestion/parametros_gold.py).
SELECT
  payment_type,
  COUNT(*) AS corridas,
  SUM(total_amount) AS soma_total_amount,
  AVG(total_amount) AS ticket_medio
FROM `${project}.${silver}.yellow_trips`
WHERE mes_referencia BETWEEN DATE '${gold_mes_inicio}' AND DATE '${gold_mes_fim}'
  AND payment_type IS NOT NULL
GROUP BY payment_type
ORDER BY corridas DESC, payment_type;
