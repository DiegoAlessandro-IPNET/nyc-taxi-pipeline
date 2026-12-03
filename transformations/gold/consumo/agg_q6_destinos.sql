-- Consumo (Looker): base da Q6 (destinos): corridas por dia e zona de destino.
-- Agrupar por do_location_id, e não pelo nome: o lookup da TLC repete nomes.
-- Só somas e contagens, por dia e sem filtro de período: o Looker escolhe o período por
-- data_referencia e calcula médias, percentuais e rankings a partir das somas (README.md).
-- data_referencia fica sempre no mês do arquivo: assim, um período de meses inteiros dá os
-- mesmos números de mes_referencia, e carregar outros meses não o muda.
-- Lê só o gold. CREATE OR REPLACE: rodar de novo não duplica. Sem cluster nem partição, porque
-- o BigQuery não deixa trocá-los com CREATE OR REPLACE.
CREATE OR REPLACE TABLE `${project}.${gold}.agg_q6_destinos` (
  data_referencia  DATE    OPTIONS (description = 'Data para o filtro de período: o dia do embarque, ou o 1º dia do mês do arquivo se o embarque tem data fora desse mês.'),
  do_location_id   INT64   OPTIONS (description = 'Zona TLC de destino, sem 264 (Unknown) e 265 (Outside of NYC).'),
  zona             STRING  OPTIONS (description = 'Nome da zona de destino. Repete em zonas diferentes (ex.: Corona em 56 e 57).'),
  borough          STRING  OPTIONS (description = 'Distrito da zona de destino.'),
  corridas         INT64   OPTIONS (description = 'Número de corridas, válidas ou não.')
)
OPTIONS (
  description = 'Base da Q6: por dia e zona de destino (sem 264 e 265), número de corridas. Todas as corridas, válidas ou não.',
  expiration_timestamp = NULL
)
AS
SELECT
  IF(DATE_TRUNC(dia, MONTH) = mes_referencia, dia, mes_referencia) AS data_referencia,
  do_location_id,
  do_zone AS zona,
  do_borough AS borough,
  SUM(corridas) AS corridas
FROM `${project}.${gold}.agg_corridas_dia`
WHERE do_location_id NOT IN (264, 265)
GROUP BY data_referencia, do_location_id, zona, borough;
