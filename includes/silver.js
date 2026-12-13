// SQL bronze -> silver de um mês, gerado a partir da linha do catálogo de schemas.
//
// Mesma lógica de ingestion/silver_sql.py (o caminho Python, usado no lab-da-academy).
// tests/test_dataform.py compila o projeto com os meses de docs/schema/catalogo_schemas.csv
// e confere que o SQL daqui é igual ao do Python. Mudou um, mude o outro.
//
// Para cada coluna de origem do mês:
//   - o nome é normalizado (minúsculas, sem `_`) e procurado nos sinônimos;
//   - tipo conversível: SAFE_CAST para o tipo-alvo (valor inválido vira NULL);
//   - coluna ausente ou vazia no mês (tipo Arrow `null`): NULL;
//   - tipo que o BigQuery não converte: NULL (o aviso vai para o log pelo Python);
//   - coluna fora do dicionário: fica só no bronze;
//   - duas colunas de origem na mesma coluna-alvo: o mês falha (os outros seguem).
// O SQL apaga a partição do mês e insere de novo numa transação (rerun não duplica).

const PRIMEIRO_MES = "2011-01-01"; // 2009 e 2010 têm outro layout (ingestion/meses.py)
const TIPO_ARROW_SEM_DADOS = "null";

// [coluna na silver, tipo, coluna no Parquet da TLC, entra na regra VALOR_NEGATIVO]
const COLUNAS_ORIGEM = [
  ["vendor_id", "INT64", "VendorID", false],
  ["pickup_datetime", "DATETIME", "tpep_pickup_datetime", false],
  ["dropoff_datetime", "DATETIME", "tpep_dropoff_datetime", false],
  ["passenger_count", "INT64", "passenger_count", false],
  ["trip_distance", "FLOAT64", "trip_distance", false],
  ["ratecode_id", "INT64", "RatecodeID", false],
  ["store_and_fwd_flag", "STRING", "store_and_fwd_flag", false],
  ["pu_location_id", "INT64", "PULocationID", false],
  ["do_location_id", "INT64", "DOLocationID", false],
  ["payment_type", "INT64", "payment_type", false],
  ["fare_amount", "FLOAT64", "fare_amount", true],
  ["extra", "FLOAT64", "extra", true],
  ["mta_tax", "FLOAT64", "mta_tax", true],
  ["tip_amount", "FLOAT64", "tip_amount", true],
  ["tolls_amount", "FLOAT64", "tolls_amount", true],
  ["improvement_surcharge", "FLOAT64", "improvement_surcharge", true],
  ["total_amount", "FLOAT64", "total_amount", true],
  ["congestion_surcharge", "FLOAT64", "congestion_surcharge", true],
  ["airport_fee", "FLOAT64", "airport_fee", true],
  ["cbd_congestion_fee", "FLOAT64", "cbd_congestion_fee", true],
].map(([nome, tipo, origem, valorUsd]) => ({ nome, tipo, origem, valorUsd }));

const COLUNAS_VALOR = COLUNAS_ORIGEM.filter((c) => c.valorUsd).map((c) => c.nome);

// [coluna na silver, coluna do taxi_zone_lookup no bronze]
const COLUNAS_ZONA = [["borough", "Borough"], ["zone", "Zone"], ["service_zone", "service_zone"]];
const ZONAS_SILVER = ["pu", "do"].flatMap((lado) => COLUNAS_ZONA.map(([nome]) => [lado, nome]));

// Ordem de colunas do INSERT (= ordem do DDL).
const COLUNAS_SILVER = [
  "mes_referencia",
  ...COLUNAS_ORIGEM.map((c) => c.nome),
  ...ZONAS_SILVER.map(([lado, nome]) => `${lado}_${nome}`),
  "schema_version",
  "flag_qualidade",
  "carregado_em",
];

function normalizarNome(nome) {
  return nome.toLowerCase().replace(/[^a-z0-9]/g, "");
}

// Nome de origem normalizado -> coluna da silver (pelo nome na silver e pelo nome na TLC).
const SINONIMOS = {};
for (const alvo of COLUNAS_ORIGEM) {
  for (const nome of [alvo.nome, alvo.origem]) {
    SINONIMOS[normalizarNome(nome)] = alvo.nome;
  }
}

// Tipo da coluna no bronze para cada tipo Arrow do catálogo.
const TIPOS_ARROW = {};
for (const t of ["int8", "int16", "int32", "int64", "uint8", "uint16", "uint32"]) TIPOS_ARROW[t] = "INT64";
for (const t of ["halffloat", "float", "double"]) TIPOS_ARROW[t] = "FLOAT64";
for (const t of ["string", "large_string", "string_view"]) TIPOS_ARROW[t] = "STRING";
for (const t of ["binary", "large_binary"]) TIPOS_ARROW[t] = "BYTES";
for (const t of ["date32[day]", "date64[ms]"]) TIPOS_ARROW[t] = "DATE";
TIPOS_ARROW.bool = "BOOL";

// Tipos de origem que o BigQuery converte para cada tipo-alvo (regras de CAST do GoogleSQL).
const CONVERSOES = {
  INT64: ["INT64", "FLOAT64", "NUMERIC", "STRING", "BOOL"],
  FLOAT64: ["INT64", "FLOAT64", "NUMERIC", "STRING"],
  STRING: ["INT64", "FLOAT64", "NUMERIC", "STRING", "BOOL", "BYTES", "DATE", "DATETIME", "TIMESTAMP"],
  DATETIME: ["DATETIME", "TIMESTAMP", "DATE", "STRING"],
};

const NOME_SEGURO = /^[A-Za-z0-9_]+$/;

function tipoBigquery(tipoArrow) {
  if (Object.prototype.hasOwnProperty.call(TIPOS_ARROW, tipoArrow)) return TIPOS_ARROW[tipoArrow];
  if (tipoArrow.startsWith("timestamp[")) return "TIMESTAMP";
  if (tipoArrow.startsWith("decimal128(") || tipoArrow.startsWith("decimal256(")) return "NUMERIC";
  const dicionario = /^dictionary<values=([^,]+),/.exec(tipoArrow);
  return dicionario ? tipoBigquery(dicionario[1]) : null;
}

// Texto de origem seguro para comentário SQL (sem quebra de linha nem crase).
function legivel(texto) {
  return texto.replace(/[\x00-\x1f\x7f`]/g, "?");
}

function somarMeses(mes, n) {
  const [ano, m] = mes.split("-").map(Number);
  const total = ano * 12 + (m - 1) + n;
  return `${Math.floor(total / 12)}-${String((total % 12) + 1).padStart(2, "0")}-01`;
}

const formatarMes = (mes) => mes.slice(0, 7);
const tabelaBronze = (mes) => `yellow_trips_${mes.slice(0, 4)}${mes.slice(5, 7)}`;
const nomeAcao = (mes) => `silver_${mes.slice(0, 4)}_${mes.slice(5, 7)}`;

function filtroParticao(mes) {
  return `mes_referencia >= DATE '${mes}' AND mes_referencia < DATE '${somarMeses(mes, 1)}'`;
}

function flagQualidade(mes) {
  const inicio = `DATETIME '${mes} 00:00:00'`;
  const fim = `DATETIME '${somarMeses(mes, 1)} 00:00:00'`;
  const negativos = COLUNAS_VALOR.map((c) => `o.${c} < 0`).join(" OR ");
  return `CASE
      WHEN o.pu_location_id IS NULL OR o.do_location_id IS NULL THEN 'SEM_LOCATION_ID'
      WHEN o.pickup_datetime IS NULL OR o.pickup_datetime < ${inicio} OR o.pickup_datetime >= ${fim} THEN 'FORA_DO_MES'
      WHEN o.dropoff_datetime IS NULL OR o.dropoff_datetime < o.pickup_datetime THEN 'DROPOFF_ANTES_PICKUP'
      WHEN o.trip_distance IS NULL OR o.trip_distance <= 0 THEN 'DISTANCIA_ZERO'
      WHEN ${negativos} THEN 'VALOR_NEGATIVO'
      ELSE 'OK'
    END`;
}

// Coluna da silver -> coluna de origem, mais as desconhecidas. Lança Error se o mês não serve.
function casarOrigens(entrada) {
  const rotulo = formatarMes(entrada.mes);
  const porAlvo = {};
  const desconhecidas = [];
  for (const [nome, tipo] of entrada.colunas) {
    const alvo = SINONIMOS[normalizarNome(nome)];
    if (alvo === undefined) {
      desconhecidas.push({ nome, tipo });
      continue;
    }
    if (porAlvo[alvo]) {
      throw new Error(
        `${rotulo}: as colunas '${porAlvo[alvo].nome}' e '${nome}' correspondem à mesma coluna da silver (${alvo})`
      );
    }
    if (!NOME_SEGURO.test(nome)) {
      throw new Error(`${rotulo}: nome de coluna inesperado '${legivel(nome)}' (seria ${alvo})`);
    }
    porAlvo[alvo] = { nome, tipo };
  }
  return { porAlvo, desconhecidas };
}

// SQL do mês. `tabelas` resolve os nomes: { silver, bronze(nomeTabela), zonas }.
function sqlMes(entrada, tabelas) {
  const mes = entrada.mes;
  if (mes < PRIMEIRO_MES) {
    throw new Error(`${formatarMes(mes)}: fora do escopo (o pipeline aceita de 2011-01 em diante)`);
  }
  const { porAlvo, desconhecidas } = casarOrigens(entrada);

  const selecao = [];
  const ausentes = [];
  const incompativeis = [];
  for (const alvo of COLUNAS_ORIGEM) {
    const origem = porAlvo[alvo.nome];
    let expressao = `CAST(NULL AS ${alvo.tipo})`;
    if (!origem || origem.tipo === TIPO_ARROW_SEM_DADOS) {
      ausentes.push(alvo.nome);
    } else if (CONVERSOES[alvo.tipo].includes(tipoBigquery(origem.tipo))) {
      expressao = `SAFE_CAST(\`${origem.nome}\` AS ${alvo.tipo})`;
    } else {
      incompativeis.push(alvo.nome);
    }
    selecao.push(`${expressao} AS ${alvo.nome}`);
  }
  const nomesDesconhecidos = desconhecidas.map((c) => legivel(c.nome));
  const colunasZona = ZONAS_SILVER.map(([lado, nome]) => `zona_${lado}.${nome} AS ${lado}_${nome}`);
  const agregadosZona = COLUNAS_ZONA.map(([silver, origem]) => `ANY_VALUE(${origem}) AS ${silver}`).join(", ");

  return `-- Gerado por includes/silver.js para ${formatarMes(mes)} (schema ${entrada.versao}). Mesma lógica de ingestion/silver_sql.py.
-- Colunas ausentes ou vazias no mês (NULL): ${ausentes.join(", ") || "nenhuma"}
-- Tipos incompatíveis (NULL, com aviso): ${incompativeis.join(", ") || "nenhum"}
-- Colunas desconhecidas (só no bronze, com aviso): ${nomesDesconhecidos.join(", ") || "nenhuma"}
BEGIN
  BEGIN TRANSACTION;

  DELETE FROM ${tabelas.silver}
  WHERE ${filtroParticao(mes)};

  INSERT INTO ${tabelas.silver} (
    ${COLUNAS_SILVER.join(", ")}
  )
  WITH
    origem AS (
      SELECT
        ${selecao.join(",\n        ")}
      FROM ${tabelas.bronze(tabelaBronze(mes))}
    ),
    -- uma linha por LocationID: um ID repetido no CSV não pode duplicar corridas
    zonas AS (
      SELECT LocationID AS location_id, ${agregadosZona}
      FROM ${tabelas.zonas}
      GROUP BY LocationID
    )
  SELECT
    DATE '${mes}' AS mes_referencia,
    ${COLUNAS_ORIGEM.map((c) => `o.${c.nome}`).join(", ")},
    ${colunasZona.join(", ")},
    '${entrada.versao}' AS schema_version,
    ${flagQualidade(mes)} AS flag_qualidade,
    CURRENT_TIMESTAMP() AS carregado_em
  FROM origem AS o
  LEFT JOIN zonas AS zona_pu ON zona_pu.location_id = o.pu_location_id
  LEFT JOIN zonas AS zona_do ON zona_do.location_id = o.do_location_id;

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
`;
}

// Mês que não serve vira uma ação que falha ao rodar, com a mensagem: os outros meses seguem.
function sqlMesOuErro(entrada, tabelas) {
  try {
    return sqlMes(entrada, tabelas);
  } catch (erro) {
    return `SELECT ERROR(${JSON.stringify(legivel(String(erro.message)))});\n`;
  }
}

module.exports = {
  COLUNAS_SILVER,
  filtroParticao,
  formatarMes,
  nomeAcao,
  sqlMes,
  sqlMesOuErro,
  tabelaBronze,
};
