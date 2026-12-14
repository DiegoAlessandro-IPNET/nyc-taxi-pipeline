// Conferências do gold e do consumo (assertions): falham se a consulta devolver linhas.
// Na carga incremental, olham só os meses trocados; com gold_completo, a tabela inteira.

const completo = variaveis.goldCompleto();
const meses = variaveis.mesesGold();

if (completo || meses.length) {
  const filtro = completo ? "TRUE" : gold.filtroMeses(meses);

  // Cada corrida da silver entra no gold exatamente uma vez.
  assert("gold_igual_silver")
    .tags(["gold"])
    .dependencies(["agg_corridas_dia"])
    .description("Soma de corridas do gold igual às linhas da silver, por mês.")
    .query((ctx) => `WITH
  silver AS (
    SELECT mes_referencia, COUNT(*) AS linhas_silver
    FROM ${ctx.ref("yellow_trips")}
    WHERE ${filtro}
    GROUP BY mes_referencia
  ),
  gold AS (
    SELECT mes_referencia, SUM(corridas) AS corridas_gold
    FROM ${ctx.ref("agg_corridas_dia")}
    WHERE ${filtro}
    GROUP BY mes_referencia
  )
SELECT mes_referencia, linhas_silver, corridas_gold
FROM silver
FULL JOIN gold USING (mes_referencia)
WHERE linhas_silver IS NULL OR corridas_gold IS NULL OR linhas_silver != corridas_gold`);

  // Grão do gold: uma linha por mês do arquivo, dia, payment_type e zona de destino.
  assert("gold_grao_unico")
    .tags(["gold"])
    .dependencies(["agg_corridas_dia"])
    .description("Uma linha por mes_referencia, dia, payment_type e do_location_id (NULL é um grupo).")
    .query((ctx) => `SELECT mes_referencia, dia, payment_type, do_location_id, COUNT(*) AS linhas
FROM ${ctx.ref("agg_corridas_dia")}
WHERE ${filtro}
GROUP BY mes_referencia, dia, payment_type, do_location_id
HAVING COUNT(*) > 1`);
}

// As tabelas de consumo somam o mesmo que o gold (cada uma com o seu recorte).
assert("consumo_igual_gold")
  .tags(["consumo"])
  .dependencies(["agg_q2_um_dia", "agg_q3_por_pagamento", "agg_q4_corridas_invalidas", "agg_q6_destinos"])
  .description("Totais das tabelas de consumo iguais aos do gold, com o mesmo recorte.")
  .query((ctx) => `WITH
  gold AS (
    SELECT
      SUM(corridas) AS corridas,
      SUM(IF(payment_type IS NOT NULL, corridas, 0)) AS corridas_com_pagamento,
      SUM(corridas_invalidas) AS corridas_invalidas,
      SUM(IF(do_location_id NOT IN (264, 265), corridas, 0)) AS corridas_destino_conhecido
    FROM ${ctx.ref("agg_corridas_dia")}
  ),
  consumo AS (
    SELECT
      (SELECT SUM(corridas) FROM ${ctx.ref("agg_q2_um_dia")}) AS corridas,
      (SELECT SUM(corridas) FROM ${ctx.ref("agg_q3_por_pagamento")}) AS corridas_com_pagamento,
      (SELECT SUM(corridas_invalidas) FROM ${ctx.ref("agg_q4_corridas_invalidas")}) AS corridas_invalidas,
      (SELECT SUM(corridas) FROM ${ctx.ref("agg_q6_destinos")}) AS corridas_destino_conhecido
  )
SELECT
  gold.corridas AS gold_corridas, consumo.corridas AS consumo_corridas,
  gold.corridas_com_pagamento AS gold_com_pagamento, consumo.corridas_com_pagamento AS consumo_com_pagamento,
  gold.corridas_invalidas AS gold_invalidas, consumo.corridas_invalidas AS consumo_invalidas,
  gold.corridas_destino_conhecido AS gold_destino_conhecido, consumo.corridas_destino_conhecido AS consumo_destino_conhecido
FROM gold CROSS JOIN consumo
WHERE gold.corridas IS DISTINCT FROM consumo.corridas
  OR gold.corridas_com_pagamento IS DISTINCT FROM consumo.corridas_com_pagamento
  OR gold.corridas_invalidas IS DISTINCT FROM consumo.corridas_invalidas
  OR gold.corridas_destino_conhecido IS DISTINCT FROM consumo.corridas_destino_conhecido`);
