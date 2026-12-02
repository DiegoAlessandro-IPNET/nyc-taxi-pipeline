-- Consumo (Looker): base da Q4 (corridas que quebram a regra): contagens por dia.
-- A regra está em ingestion/parametros_gold.py.
-- Só somas e contagens, por dia e sem filtro de período: o Looker escolhe o período por
-- data_referencia e calcula médias, percentuais e rankings a partir das somas (README.md).
-- data_referencia fica sempre no mês do arquivo: assim, um período de meses inteiros dá os
-- mesmos números de mes_referencia, e carregar outros meses não o muda.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica. Sem cluster nem partição, porque
-- o BigQuery não deixa trocá-los com CREATE OR REPLACE.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q4_corridas_invalidas` (
  data_referencia     DATE    OPTIONS (description = 'Data para o filtro de período: o dia do embarque, ou o 1º dia do mês do arquivo se o embarque tem data fora desse mês.'),
  corridas            INT64   OPTIONS (description = 'Número de corridas, válidas ou não: denominador dos percentuais.'),
  corridas_invalidas  INT64   OPTIONS (description = 'Corridas que falham pelo menos uma das seis condições (corridas distintas).'),
  falha_distancia     INT64   OPTIONS (description = 'Corridas que falham a condição de distância.'),
  falha_valor         INT64   OPTIONS (description = 'Corridas que falham a condição de valor.'),
  falha_ordem         INT64   OPTIONS (description = 'Corridas que falham a ordem dos horários.'),
  falha_duracao       INT64   OPTIONS (description = 'Corridas que falham a condição de duração.'),
  falha_origem        INT64   OPTIONS (description = 'Corridas que falham a condição de origem.'),
  falha_destino       INT64   OPTIONS (description = 'Corridas que falham a condição de destino.')
)
OPTIONS (
  description = 'Base da Q4: por dia, corridas, corridas inválidas pela regra do enunciado e falhas de cada condição. Uma corrida entra em cada falha que tiver, então as falhas não somam o total.',
  expiration_timestamp = NULL
)
AS
SELECT
  IF(DATE_TRUNC(dia, MONTH) = mes_referencia, dia, mes_referencia) AS data_referencia,
  SUM(corridas) AS corridas,
  SUM(corridas_invalidas) AS corridas_invalidas,
  SUM(falha_distancia) AS falha_distancia,
  SUM(falha_valor) AS falha_valor,
  SUM(falha_ordem) AS falha_ordem,
  SUM(falha_duracao) AS falha_duracao,
  SUM(falha_origem) AS falha_origem,
  SUM(falha_destino) AS falha_destino
FROM `${project}.${gold}.agg_corridas_dia`
GROUP BY data_referencia;
