// Conferências da silver (assertions): rodam depois das ações dos meses e falham se a
// consulta devolver alguma linha. Só leem os meses do catálogo recebido.

const entradas = variaveis.catalogo();

if (entradas.length) {
  const meses = entradas.map((e) => `DATE '${e.mes}'`).join(", ");
  const dependencias = entradas.map((e) => silver.nomeAcao(e.mes));

  // Mesmo número de linhas no bronze e na silver, mês a mês (a silver não descarta linhas).
  // COUNT(*) da tabela inteira do bronze lê só metadados.
  assert("silver_igual_bronze")
    .tags(["silver"])
    .dependencies(dependencias)
    .description("Linhas da silver iguais às do bronze em cada mês carregado.")
    .query((ctx) => {
      const bronze = entradas
        .map((e) => `    SELECT DATE '${e.mes}' AS mes_referencia, (SELECT COUNT(*) FROM ${ctx.ref(variaveis.bronze, silver.tabelaBronze(e.mes))}) AS linhas_bronze`)
        .join("\n    UNION ALL\n");
      return `WITH
  bronze AS (
${bronze}
  ),
  silver AS (
    SELECT mes_referencia, COUNT(*) AS linhas_silver
    FROM ${ctx.ref("yellow_trips")}
    WHERE mes_referencia IN (${meses})
    GROUP BY mes_referencia
  )
SELECT mes_referencia, linhas_bronze, linhas_silver
FROM bronze
LEFT JOIN silver USING (mes_referencia)
WHERE linhas_silver IS NULL OR linhas_silver != linhas_bronze`;
    });

  // flag_qualidade só com os valores documentados.
  assert("silver_flag_qualidade")
    .tags(["silver"])
    .dependencies(dependencias)
    .description("flag_qualidade só com OK ou um dos problemas documentados.")
    .query((ctx) => `SELECT mes_referencia, flag_qualidade, COUNT(*) AS linhas
FROM ${ctx.ref("yellow_trips")}
WHERE mes_referencia IN (${meses})
  AND flag_qualidade NOT IN ('OK', 'SEM_LOCATION_ID', 'FORA_DO_MES', 'DROPOFF_ANTES_PICKUP', 'DISTANCIA_ZERO', 'VALOR_NEGATIVO')
GROUP BY mes_referencia, flag_qualidade`);
}
