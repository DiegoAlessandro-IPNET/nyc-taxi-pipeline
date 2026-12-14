// Gold (agg_corridas_dia): regra de corrida válida e trechos do SQL da carga completa e da
// incremental. O SELECT fica em definitions/gold/agg_corridas_dia.sqlx.
//
// Mesma lógica de transformations/gold/agg_corridas_dia.sql e ingestion/gold_sql.py (o
// caminho Python, usado no lab-da-academy). tests/test_dataform.py confere que o SQL
// compilado é o mesmo e que REGRA e PARAMETROS são os de ingestion/parametros_gold.py.

// Regra de corrida válida (do enunciado). Valor NULL numa condição conta como falha.
const REGRA = {
  distancia_minima: 0, // milhas: válida se trip_distance > 0
  valor_minimo: 0, // USD: válida se total_amount > 0
  duracao_min_segundos: 60, // válida se 60 s <= dropoff - pickup <= 10800 s (3 h)
  duracao_max_segundos: 10800,
  location_id_min: 1, // válida se PU/DOLocationID entre 1 e 263
  location_id_max: 263, // 264 = Unknown, 265 = Outside of NYC
};

// Resumo (sha256) da regra, gravado no label "parametros" do gold: a carga incremental se
// recusa a misturar meses montados com regras diferentes. Calculado por
// ingestion/parametros_gold.py (o teste confere).
const PARAMETROS = "82d8b14fc7e0";

const COLUNAS = [
  "mes_referencia", "dia", "payment_type", "do_location_id", "do_borough", "do_zone",
  "corridas", "soma_total_amount", "qtd_total_amount", "soma_trip_distance", "qtd_trip_distance",
  "corridas_invalidas", "falha_distancia", "falha_valor", "falha_ordem", "falha_duracao",
  "falha_origem", "falha_destino",
];

const DESCRICAO =
  "Corridas Yellow Taxi de todos os meses carregados na silver, por mês do arquivo, dia do embarque, payment_type e zona de destino. Todas as corridas, com contagem das inválidas pela regra de corrida válida.";

function filtroMeses(meses) {
  if (!meses.length) return "FALSE"; // ação desligada (sem meses)
  return `mes_referencia IN (${meses.map((m) => `DATE '${m}'`).join(", ")})`;
}

// Carga completa: CREATE OR REPLACE com as colunas documentadas (vem antes do SELECT).
function criar(tabela) {
  const r = REGRA;
  return `CREATE OR REPLACE TABLE ${tabela} (
  -- grão
  mes_referencia      DATE    OPTIONS (description = 'Mês do arquivo da TLC (1º dia), como na silver. Chave da carga incremental.'),
  dia                 DATE    OPTIONS (description = 'Data do embarque: DATE(pickup_datetime). Pode cair fora do mês do arquivo em corridas com data errada.'),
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
  falha_distancia     INT64   OPTIONS (description = 'Corridas com trip_distance nulo ou <= ${r.distancia_minima}.'),
  falha_valor         INT64   OPTIONS (description = 'Corridas com total_amount nulo ou <= ${r.valor_minimo}.'),
  falha_ordem         INT64   OPTIONS (description = 'Corridas com pickup ou dropoff nulo, ou com dropoff que não é posterior ao pickup.'),
  falha_duracao       INT64   OPTIONS (description = 'Corridas com pickup ou dropoff nulo, ou com duração fora de ${r.duracao_min_segundos}..${r.duracao_max_segundos} segundos.'),
  falha_origem        INT64   OPTIONS (description = 'Corridas com pu_location_id nulo ou fora de ${r.location_id_min}..${r.location_id_max}.'),
  falha_destino       INT64   OPTIONS (description = 'Corridas com do_location_id nulo ou fora de ${r.location_id_min}..${r.location_id_max}.')
)
CLUSTER BY dia
OPTIONS (
  description = '${DESCRICAO}',
  expiration_timestamp = NULL,
  labels = [('parametros', '${PARAMETROS}')]
)
AS`;
}

// Carga incremental: confere o gold existente (como ingestion/bigquery_load.conferir_gold) e
// abre a transação que apaga os meses e insere de novo (vem antes do SELECT).
function inicioIncremental(tabela, projeto, dataset, meses) {
  const refazer = "reconstrua com a variável gold_completo=true";
  return `-- Recusa a carga incremental num gold com outro schema ou outra regra (lê só metadados).
ASSERT (
  SELECT STRING_AGG(column_name, ',' ORDER BY ordinal_position)
  FROM \`${projeto}.${dataset}.INFORMATION_SCHEMA.COLUMNS\`
  WHERE table_name = 'agg_corridas_dia'
) = '${COLUNAS.join(",")}' AS 'o gold não existe ou tem outro schema: ${refazer}';

ASSERT (
  SELECT COUNT(*)
  FROM \`${projeto}.${dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS\`
  WHERE table_name = 'agg_corridas_dia'
    AND option_name = 'labels'
    AND option_value LIKE '%${PARAMETROS}%'
) = 1 AS 'o gold foi montado com outra regra (label parametros diferente de ${PARAMETROS}): ${refazer}';

BEGIN
  BEGIN TRANSACTION;

  DELETE FROM ${tabela}
  WHERE ${filtroMeses(meses)};

  INSERT INTO ${tabela} (
    ${COLUNAS.join(", ")}
  )`;
}

const FIM_INCREMENTAL = `;

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;`;

module.exports = { REGRA, PARAMETROS, COLUNAS, DESCRICAO, filtroMeses, criar, inicioIncremental, FIM_INCREMENTAL };
