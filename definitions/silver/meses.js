// Uma ação por mês do catálogo recebido: refaz a partição do mês na silver (DELETE + INSERT
// numa transação). O SQL é gerado por includes/silver.js a partir das colunas do mês.

for (const entrada of variaveis.catalogo()) {
  operate(silver.nomeAcao(entrada.mes))
    .tags(["silver"])
    .description(`Silver de ${silver.formatarMes(entrada.mes)}: bronze padronizado no schema único (schema ${entrada.versao}).`)
    .queries((ctx) =>
      silver.sqlMesOuErro(entrada, {
        silver: ctx.ref("yellow_trips"),
        bronze: (tabela) => ctx.ref(variaveis.bronze, tabela),
        zonas: ctx.ref(variaveis.bronze, "taxi_zone_lookup"),
      })
    );
}
