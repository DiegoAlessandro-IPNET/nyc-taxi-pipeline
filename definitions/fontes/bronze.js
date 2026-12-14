// Tabelas do bronze, carregadas pelo Cloud Run Job (Python): o Dataform só as lê.
// As mensais (yellow_trips_AAAAMM) são declaradas só para os meses do catálogo recebido.

declare({ schema: variaveis.bronze, name: "taxi_zone_lookup", description: "Zonas da TLC (CSV), carregadas pelo job." });
declare({ schema: variaveis.bronze, name: "catalogo_schemas", description: "Catálogo de schemas dos Parquet mensais, gravado pelo job." });

for (const entrada of variaveis.catalogo()) {
  declare({
    schema: variaveis.bronze,
    name: silver.tabelaBronze(entrada.mes),
    description: `Parquet da TLC de ${silver.formatarMes(entrada.mes)}, no schema original.`,
  });
}
