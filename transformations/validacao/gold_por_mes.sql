-- Retrato do gold por mês do arquivo, para comparar antes e depois de uma carga incremental.
--
-- - impressao_exata: muda se qualquer valor de qualquer linha do mês mudar. Serve para os
--   meses que não podem ter sido tocados.
-- - impressao_sem_somas: a mesma coisa sem as duas somas FLOAT64. Serve para o mês refeito:
--   somas em outra ordem podem mudar nos últimos dígitos (compare-as com tolerância).
-- - chaves_repetidas: tem de ser 0 (uma linha por dia × payment_type × do_location_id).
-- Lê a tabela inteira (uns 50 MB). Só leitura.
SELECT
  mes_referencia,
  COUNT(*) AS linhas,
  COUNT(*) - COUNT(DISTINCT FORMAT('%t|%t|%t', dia, payment_type, do_location_id)) AS chaves_repetidas,
  SUM(corridas) AS corridas,
  SUM(soma_total_amount) AS soma_total_amount,
  SUM(qtd_total_amount) AS qtd_total_amount,
  SUM(soma_trip_distance) AS soma_trip_distance,
  SUM(qtd_trip_distance) AS qtd_trip_distance,
  SUM(corridas_invalidas) AS corridas_invalidas,
  SUM(falha_distancia) AS falha_distancia,
  SUM(falha_valor) AS falha_valor,
  SUM(falha_ordem) AS falha_ordem,
  SUM(falha_duracao) AS falha_duracao,
  SUM(falha_origem) AS falha_origem,
  SUM(falha_destino) AS falha_destino,
  BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING(g))) AS impressao_exata,
  BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING((SELECT AS STRUCT g.* EXCEPT (soma_total_amount, soma_trip_distance))))) AS impressao_sem_somas
FROM `${project}.${gold}.agg_corridas_dia` AS g
GROUP BY mes_referencia
ORDER BY mes_referencia;
