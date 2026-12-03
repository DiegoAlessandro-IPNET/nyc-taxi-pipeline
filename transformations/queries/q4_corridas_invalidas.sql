-- Q4. Corridas que quebram a regra
-- Na tabela inteira: quantas corridas são inválidas (falham pelo menos uma das seis
-- condições) e quantas falham cada condição. Uma corrida pode falhar mais de uma condição
-- e, nesse caso, entra em cada contagem de falha. A contagem de inválidas é de corridas
-- distintas. Devolve uma linha.
--
-- Lê a tabela de consumo com o período de consulta_* (padrão: o da apresentação), como o Looker.
-- A regra (do enunciado) e os limites estão em ingestion/parametros_gold.py.
-- Referência direto na silver: silver/q4_corridas_invalidas.sql.
SELECT
  COALESCE(SUM(corridas_invalidas), 0) AS corridas_invalidas,
  COALESCE(SUM(falha_distancia), 0) AS falha_distancia,
  COALESCE(SUM(falha_valor), 0) AS falha_valor,
  COALESCE(SUM(falha_ordem), 0) AS falha_ordem,
  COALESCE(SUM(falha_duracao), 0) AS falha_duracao,
  COALESCE(SUM(falha_origem), 0) AS falha_origem,
  COALESCE(SUM(falha_destino), 0) AS falha_destino
FROM `${project}.${gold}.agg_q4_corridas_invalidas`
WHERE data_referencia BETWEEN DATE '${consulta_inicio}' AND DATE '${consulta_fim}';
