-- Gold: corridas agregadas por mês do arquivo × dia do embarque × forma de pagamento ×
-- zona de destino.
--
-- Base das consultas do dashboard (transformations/queries/). Documentação:
-- docs/schema/gold_agg_corridas_dia.md.
--
-- Placeholders: ${project}, ${silver} e ${gold} vêm das variáveis de ambiente; o período
-- (gold_mes_inicio, gold_mes_fim) e os limites da regra de corrida válida (regra_*) vêm
-- de ingestion/parametros_gold.py. Todos são trocados por ingestion/sql.py.
--
-- - Não descarta corridas: as consultas usam todas as corridas do período, válidas ou
--   não. A regra de corrida válida (do enunciado) só conta as inválidas.
-- - Uma corrida inválida conta uma vez em corridas_invalidas e uma vez em cada falha_*
--   que tiver. Valor NULL numa condição conta como falha.
-- - Lê só os meses do período da entrega (mes_referencia), para que as respostas não
--   mudem com meses de demonstração ou com cargas novas na silver.
-- - Este arquivo é a reconstrução completa e atômica (CREATE OR REPLACE). Rodar de novo
--   não duplica.
-- - A carga incremental (ingestion/gold_sql.py) usa o mesmo SELECT: o que vem depois da
--   linha "AS", com o filtro de período trocado pelos meses carregados. mes_referencia
--   está no grão por isso: o arquivo de um mês traz corridas de dias de outros meses.
-- - O label "parametros" identifica o período e a regra usados; a carga incremental se
--   recusa a misturar meses montados com parâmetros diferentes.
-- - A lista de colunas abaixo é posicional: tem de seguir a ordem do SELECT final
--   (tests/test_gold.py confere).

CREATE OR REPLACE TABLE `${project}.${gold}.agg_corridas_dia` (
  -- grão
  mes_referencia      DATE    OPTIONS (description = 'Mês do arquivo da TLC (1º dia), como na silver. Chave da carga incremental.'),
  dia                 DATE    OPTIONS (description = 'Data do embarque: DATE(pickup_datetime). Pode cair fora do período em corridas com data errada.'),
  payment_type        INT64   OPTIONS (description = 'Código da forma de pagamento. NULL forma um grupo próprio.'),
  do_location_id      INT64   OPTIONS (description = 'Zona TLC de desembarque. Agrupar por ela, não pelo nome: o lookup repete nomes (ex.: Corona em 56 e 57).'),
  do_borough          STRING  OPTIONS (description = 'Distrito da zona de desembarque (depende só de do_location_id).'),
  do_zone             STRING  OPTIONS (description = 'Nome da zona de desembarque (depende só de do_location_id).'),

  -- medidas (todas as corridas, válidas ou não)
  corridas            INT64   OPTIONS (description = 'Número de corridas.'),
  soma_total_amount   FLOAT64 OPTIONS (description = 'SUM(total_amount), em USD.'),
  qtd_total_amount    INT64   OPTIONS (description = 'COUNT(total_amount): corridas com total_amount não nulo. Média = SUM(soma_total_amount) / SUM(qtd_total_amount).'),
  soma_trip_distance  FLOAT64 OPTIONS (description = 'SUM(trip_distance), em milhas.'),
  qtd_trip_distance   INT64   OPTIONS (description = 'COUNT(trip_distance): corridas com trip_distance não nulo. Média = SUM(soma_trip_distance) / SUM(qtd_trip_distance).'),

  -- regra de corrida válida (do enunciado)
  corridas_invalidas  INT64   OPTIONS (description = 'Corridas que falham pelo menos uma das seis condições (cada corrida conta uma vez).'),
  falha_distancia     INT64   OPTIONS (description = 'Corridas com trip_distance nulo ou <= ${regra_distancia_minima}.'),
  falha_valor         INT64   OPTIONS (description = 'Corridas com total_amount nulo ou <= ${regra_valor_minimo}.'),
  falha_ordem         INT64   OPTIONS (description = 'Corridas com pickup ou dropoff nulo, ou com dropoff que não é posterior ao pickup.'),
  falha_duracao       INT64   OPTIONS (description = 'Corridas com pickup ou dropoff nulo, ou com duração fora de ${regra_duracao_min_segundos}..${regra_duracao_max_segundos} segundos.'),
  falha_origem        INT64   OPTIONS (description = 'Corridas com pu_location_id nulo ou fora de ${regra_location_id_min}..${regra_location_id_max}.'),
  falha_destino       INT64   OPTIONS (description = 'Corridas com do_location_id nulo ou fora de ${regra_location_id_min}..${regra_location_id_max}.')
)
CLUSTER BY dia
OPTIONS (
  description = 'Corridas Yellow Taxi de ${gold_mes_inicio} a ${gold_mes_fim} (mes_referencia da silver), por mês do arquivo, dia do embarque, payment_type e zona de destino. Todas as corridas, com contagem das inválidas pela regra de corrida válida.',
  expiration_timestamp = NULL,
  labels = [('parametros', '${gold_parametros}')]
)
AS
WITH
  corridas AS (
    SELECT
      mes_referencia,
      DATE(pickup_datetime) AS dia,
      payment_type,
      do_location_id,
      do_borough,
      do_zone,
      total_amount,
      trip_distance,
      -- regra de corrida válida: TRUE = falha (NULL também falha)
      NOT COALESCE(trip_distance > ${regra_distancia_minima}, FALSE) AS falha_distancia,
      NOT COALESCE(total_amount > ${regra_valor_minimo}, FALSE) AS falha_valor,
      NOT COALESCE(dropoff_datetime > pickup_datetime, FALSE) AS falha_ordem,
      NOT COALESCE(dropoff_datetime BETWEEN DATETIME_ADD(pickup_datetime, INTERVAL ${regra_duracao_min_segundos} SECOND) AND DATETIME_ADD(pickup_datetime, INTERVAL ${regra_duracao_max_segundos} SECOND), FALSE) AS falha_duracao,
      NOT COALESCE(pu_location_id BETWEEN ${regra_location_id_min} AND ${regra_location_id_max}, FALSE) AS falha_origem,
      NOT COALESCE(do_location_id BETWEEN ${regra_location_id_min} AND ${regra_location_id_max}, FALSE) AS falha_destino
    FROM `${project}.${silver}.yellow_trips`
    WHERE mes_referencia BETWEEN DATE '${gold_mes_inicio}' AND DATE '${gold_mes_fim}'
  )
SELECT
  mes_referencia,
  dia,
  payment_type,
  do_location_id,
  ANY_VALUE(do_borough) AS do_borough,
  ANY_VALUE(do_zone) AS do_zone,
  COUNT(*) AS corridas,
  SUM(total_amount) AS soma_total_amount,
  COUNT(total_amount) AS qtd_total_amount,
  SUM(trip_distance) AS soma_trip_distance,
  COUNT(trip_distance) AS qtd_trip_distance,
  COUNTIF(falha_distancia OR falha_valor OR falha_ordem OR falha_duracao OR falha_origem OR falha_destino) AS corridas_invalidas,
  COUNTIF(falha_distancia) AS falha_distancia,
  COUNTIF(falha_valor) AS falha_valor,
  COUNTIF(falha_ordem) AS falha_ordem,
  COUNTIF(falha_duracao) AS falha_duracao,
  COUNTIF(falha_origem) AS falha_origem,
  COUNTIF(falha_destino) AS falha_destino
FROM corridas
GROUP BY mes_referencia, dia, payment_type, do_location_id;
