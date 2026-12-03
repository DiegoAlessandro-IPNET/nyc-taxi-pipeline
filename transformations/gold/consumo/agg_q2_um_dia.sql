-- Consumo (Looker): base da Q2 (um dia): corridas, valor e distância por dia.
-- Só somas e contagens, por dia e sem filtro de período: o Looker escolhe o período por
-- data_referencia e calcula médias, percentuais e rankings a partir das somas (README.md).
-- data_referencia fica sempre no mês do arquivo: assim, um período de meses inteiros dá os
-- mesmos números de mes_referencia, e carregar outros meses não o muda.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica. Sem cluster nem partição, porque
-- o BigQuery não deixa trocá-los com CREATE OR REPLACE.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q2_um_dia` (
  data_referencia     DATE    OPTIONS (description = 'Data para o filtro de período: o dia do embarque, ou o 1º dia do mês do arquivo se o embarque tem data fora desse mês.'),
  corridas            INT64   OPTIONS (description = 'Número de corridas, válidas ou não.'),
  soma_total_amount   FLOAT64 OPTIONS (description = 'SUM(total_amount), em USD.'),
  soma_trip_distance  FLOAT64 OPTIONS (description = 'SUM(trip_distance), em milhas. Inclui corridas com distância absurda: o enunciado pede todas.'),
  qtd_trip_distance   INT64   OPTIONS (description = 'COUNT(trip_distance). Média = SUM(soma_trip_distance) / SUM(qtd_trip_distance).')
)
OPTIONS (
  description = 'Base da Q2: por dia, número de corridas, soma de total_amount e soma e contagem de trip_distance. Todas as corridas.',
  expiration_timestamp = NULL
)
AS
SELECT
  IF(DATE_TRUNC(dia, MONTH) = mes_referencia, dia, mes_referencia) AS data_referencia,
  SUM(corridas) AS corridas,
  SUM(soma_total_amount) AS soma_total_amount,
  SUM(soma_trip_distance) AS soma_trip_distance,
  SUM(qtd_trip_distance) AS qtd_trip_distance
FROM `${project}.${gold}.agg_corridas_dia`
GROUP BY data_referencia;
