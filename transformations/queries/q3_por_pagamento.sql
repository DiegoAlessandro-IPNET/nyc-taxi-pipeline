-- Q3. Por meio de pagamento
-- Na tabela inteira, para cada payment_type não nulo, calcule o número de corridas, a soma
-- de total_amount e o ticket médio. O ticket médio é AVG(total_amount). Ordene do maior
-- número de corridas para o menor.
--
-- Lê a tabela de consumo com o período de consulta_* (padrão: o da apresentação), como o Looker.
-- Ticket médio = soma / qtd_total_amount (o AVG ignora NULL). Empate desfeito por payment_type.
-- Referência direto na silver: silver/q3_por_pagamento.sql.
SELECT
  payment_type,
  SUM(corridas) AS corridas,
  SUM(soma_total_amount) AS soma_total_amount,
  SAFE_DIVIDE(SUM(soma_total_amount), SUM(qtd_total_amount)) AS ticket_medio
FROM `${project}.${gold}.agg_q3_por_pagamento`
WHERE data_referencia BETWEEN DATE '${consulta_inicio}' AND DATE '${consulta_fim}'
GROUP BY payment_type
ORDER BY corridas DESC, payment_type;
