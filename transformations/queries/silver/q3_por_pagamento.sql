-- Q3 direto na silver (referência para o teste do gold; mesma pergunta de ../q3_por_pagamento.sql).
-- Mesmo período da consulta: meses inteiros, por mes_referencia (consulta_inicio e consulta_fim).
SELECT
  payment_type,
  COUNT(*) AS corridas,
  SUM(total_amount) AS soma_total_amount,
  AVG(total_amount) AS ticket_medio
FROM `${project}.${silver}.yellow_trips`
WHERE mes_referencia BETWEEN DATE '${consulta_inicio}' AND DATE '${consulta_fim}'
  AND payment_type IS NOT NULL
GROUP BY payment_type
ORDER BY corridas DESC, payment_type;
