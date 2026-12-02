-- Consumo (Looker): base da Q3 (por forma de pagamento): corridas e valor por dia.
-- Só somas e contagens, por dia e sem filtro de período: o Looker escolhe o período por
-- data_referencia e calcula médias, percentuais e rankings a partir das somas (README.md).
-- data_referencia fica sempre no mês do arquivo: assim, um período de meses inteiros dá os
-- mesmos números de mes_referencia, e carregar outros meses não o muda.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica. Sem cluster nem partição, porque
-- o BigQuery não deixa trocá-los com CREATE OR REPLACE.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q3_por_pagamento` (
  data_referencia    DATE    OPTIONS (description = 'Data para o filtro de período: o dia do embarque, ou o 1º dia do mês do arquivo se o embarque tem data fora desse mês.'),
  payment_type       INT64   OPTIONS (description = 'Código da forma de pagamento (não nulo).'),
  corridas           INT64   OPTIONS (description = 'Número de corridas, válidas ou não.'),
  soma_total_amount  FLOAT64 OPTIONS (description = 'SUM(total_amount), em USD. Inclui estornos (valores negativos).'),
  qtd_total_amount   INT64   OPTIONS (description = 'COUNT(total_amount). Ticket médio = SUM(soma_total_amount) / SUM(qtd_total_amount).')
)
OPTIONS (
  description = 'Base da Q3: por dia e payment_type não nulo, número de corridas e soma e contagem de total_amount.',
  expiration_timestamp = NULL
)
AS
SELECT
  IF(DATE_TRUNC(dia, MONTH) = mes_referencia, dia, mes_referencia) AS data_referencia,
  payment_type,
  SUM(corridas) AS corridas,
  SUM(soma_total_amount) AS soma_total_amount,
  SUM(qtd_total_amount) AS qtd_total_amount
FROM `${project}.${gold}.agg_corridas_dia`
WHERE payment_type IS NOT NULL
GROUP BY data_referencia, payment_type;
