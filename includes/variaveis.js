// Variáveis de compilação do Dataform (workflow_settings.yaml tem os padrões).
//
// Quem dispara a execução (o Cloud Run Job, por ingestion/dataform.py, ou a interface do
// Dataform) passa:
//   bronze, silver, gold: datasets do ambiente;
//   catalogo: JSON com as linhas de bronze.catalogo_schemas dos meses a carregar na silver,
//             [{"mes": "2019-01-01", "versao": "v6", "colunas": [["VendorID", "int64"], ...]}];
//   meses: meses do gold, separados por vírgula (AAAA-MM-01). Vazio: os meses do catálogo;
//   gold_completo: "true" reconstrói o gold inteiro a partir da silver (CREATE OR REPLACE).

const vars = dataform.projectConfig.vars || {};

const MES = /^\d{4}-\d{2}-01$/;

function dataset(nome) {
  const valor = vars[nome];
  if (!valor || !/^[A-Za-z0-9_]+$/.test(valor)) {
    throw new Error(`variável ${nome}: nome de dataset inválido (${JSON.stringify(valor)})`);
  }
  return valor;
}

function validarMes(mes, origem) {
  if (!MES.test(mes)) {
    throw new Error(`${origem}: mês inválido ${JSON.stringify(mes)} (esperado AAAA-MM-01)`);
  }
  return mes;
}

// Entradas do catálogo, por mês, sem repetição.
function catalogo() {
  const texto = (vars.catalogo || "").trim();
  if (!texto) {
    return [];
  }
  const entradas = JSON.parse(texto);
  if (!Array.isArray(entradas)) {
    throw new Error("variável catalogo: esperada uma lista JSON");
  }
  const vistos = new Set();
  for (const entrada of entradas) {
    validarMes(entrada.mes, "variável catalogo");
    if (vistos.has(entrada.mes)) {
      throw new Error(`variável catalogo: ${entrada.mes} repetido`);
    }
    vistos.add(entrada.mes);
    if (!/^v\d+$/.test(entrada.versao || "") || !Array.isArray(entrada.colunas)) {
      throw new Error(`variável catalogo: ${entrada.mes} sem versao ou colunas`);
    }
  }
  return entradas.slice().sort((a, b) => (a.mes < b.mes ? -1 : 1));
}

// Meses do gold, ordenados e sem repetição.
function mesesGold() {
  const texto = (vars.meses || "").trim();
  const meses = texto
    ? texto.split(",").map((m) => validarMes(m.trim(), "variável meses"))
    : catalogo().map((e) => e.mes);
  return Array.from(new Set(meses)).sort();
}

function goldCompleto() {
  const valor = (vars.gold_completo || "false").trim().toLowerCase();
  if (valor !== "true" && valor !== "false") {
    throw new Error(`variável gold_completo: esperado true ou false, não ${JSON.stringify(vars.gold_completo)}`);
  }
  return valor === "true";
}

module.exports = {
  bronze: dataset("bronze"),
  silver: dataset("silver"),
  gold: dataset("gold"),
  catalogo,
  mesesGold,
  goldCompleto,
};
