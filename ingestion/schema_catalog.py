"""Passo 0: catálogo de schemas dos Parquet mensais da TLC.

Lê só o rodapé (metadados) de cada arquivo via HTTP, com requisições Range,
sem baixar os dados. Gera:
  - <out>/catalogo_schemas.csv: 1 linha por mês (mesmos campos da tabela
    diego_bronze.catalogo_schemas), com upsert por mês;
  - <out>/diferencas.md: resumo das versões de schema.

Uso:
    python -m ingestion.schema_catalog --start 2023-01 --end 2024-12 --out docs/schema/

A ingestão reaproveita `catalogar_mes` para gravar o catálogo no BigQuery.
"""

from __future__ import annotations

import argparse
import csv
import functools
import hashlib
import json
import logging
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import aiohttp
import fsspec
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.meses import (
    formatar_faixas,
    formatar_mes,
    iterar_meses,
    nome_arquivo,
    parse_mes,
    url_origem,
)

logger = logging.getLogger(__name__)

USER_AGENT = "nyc-taxi-pipeline/0.1"
TIMEOUT_HTTP_S = 60
# Sem bloco pequeno, o fsspec leria blocos de 5 MB; o rodapé tem poucos KB.
BLOCO_LEITURA_BYTES = 64 * 1024
TENTATIVAS = 3
ESPERA_INICIAL_S = 2.0
# A CDN da TLC responde 403 (e não 404) para mês ainda não publicado.
STATUS_INDISPONIVEL = frozenset({403, 404})

ARQUIVO_CSV = "catalogo_schemas.csv"
ARQUIVO_RELATORIO = "diferencas.md"
CAMPOS_CSV = (
    "mes_referencia",
    "arquivo",
    "linhas_arquivo",
    "n_colunas",
    "schema_hash",
    "schema_version",
    "colunas",
    "catalogado_em",
)


class MesIndisponivel(Exception):
    """O arquivo do mês não existe na origem (ainda não publicado)."""


@dataclass(frozen=True)
class Coluna:
    nome: str
    tipo: str


@dataclass(frozen=True)
class EntradaCatalogo:
    mes_referencia: date
    arquivo: str
    linhas_arquivo: int
    colunas: tuple[Coluna, ...]
    schema_hash: str
    schema_version: str
    catalogado_em: datetime

    @property
    def n_colunas(self) -> int:
        return len(self.colunas)


# ---------------------------------------------------------------- leitura


@functools.cache
def _sistema_http() -> fsspec.AbstractFileSystem:
    return fsspec.filesystem(
        "https",
        client_kwargs={
            "headers": {"User-Agent": USER_AGENT},
            "timeout": aiohttp.ClientTimeout(total=TIMEOUT_HTTP_S),
        },
    )


def _status_http(erro: BaseException) -> int | None:
    """Status HTTP do erro, olhando também as causas encadeadas."""
    atual: BaseException | None = erro
    while atual is not None:
        if isinstance(atual, aiohttp.ClientResponseError):
            return atual.status
        atual = atual.__cause__
    return None


def eh_indisponivel(erro: BaseException) -> bool:
    """403/404 significa mês não publicado.

    O fsspec embrulha falhas do HEAD/GET em FileNotFoundError, inclusive timeouts;
    por isso olhamos o status HTTP da causa antes de concluir que o mês não existe.
    """
    status = _status_http(erro)
    if status is not None:
        return status in STATUS_INDISPONIVEL
    return isinstance(erro, FileNotFoundError) and erro.__cause__ is None


def _ler_rodape(url: str) -> tuple[pa.Schema, int]:
    if url.startswith(("http://", "https://")):
        arquivo = _sistema_http().open(
            url, "rb", block_size=BLOCO_LEITURA_BYTES, cache_type="bytes"
        )
    else:
        arquivo = fsspec.open(url, "rb").open()
    with arquivo:
        metadados = pq.read_metadata(arquivo)
    return metadados.schema.to_arrow_schema(), metadados.num_rows


def ler_schema(url: str) -> tuple[pa.Schema, int]:
    """Schema Arrow e nº de linhas de um Parquet, lendo só o rodapé.

    Aceita URL HTTP(S) ou caminho local. Levanta MesIndisponivel em 403/404 e
    repete até TENTATIVAS vezes em erros de rede/5xx.
    """
    for tentativa in range(1, TENTATIVAS + 1):
        try:
            return _ler_rodape(url)
        except (aiohttp.ClientError, TimeoutError, OSError) as erro:
            if eh_indisponivel(erro):
                raise MesIndisponivel(url) from erro
            if tentativa == TENTATIVAS:
                raise
            espera = ESPERA_INICIAL_S * 2 ** (tentativa - 1)
            logger.warning(
                "falha ao ler %s (tentativa %d/%d): %r; nova tentativa em %.0fs",
                url, tentativa, TENTATIVAS, erro, espera,
            )
            time.sleep(espera)
    raise AssertionError("inalcançável")


# ---------------------------------------------------------------- catálogo


def colunas_de(schema: pa.Schema) -> tuple[Coluna, ...]:
    """Colunas na ordem original, com o nome exatamente como veio e o tipo Arrow."""
    return tuple(Coluna(campo.name, str(campo.type)) for campo in schema)


def calcular_hash(colunas: Iterable[Coluna]) -> str:
    """sha256 dos pares nome:tipo ordenados (ordem das colunas não importa; grafia importa)."""
    pares = sorted(f"{c.nome}:{c.tipo}" for c in colunas)
    return hashlib.sha256("\n".join(pares).encode("utf-8")).hexdigest()


def _numero_versao(versao: str) -> int:
    return int(versao.lstrip("v"))


def atribuir_versao(schema_hash: str, versoes_conhecidas: dict[str, str]) -> str:
    """Versão "só acrescenta": hash conhecido mantém a versão; hash novo ganha a próxima.

    Registra o hash novo em `versoes_conhecidas`. Nunca renumera versões existentes,
    porque a silver grava `schema_version` em cada linha.
    """
    if schema_hash not in versoes_conhecidas:
        maior = max((_numero_versao(v) for v in versoes_conhecidas.values()), default=0)
        versoes_conhecidas[schema_hash] = f"v{maior + 1}"
    return versoes_conhecidas[schema_hash]


def catalogar_mes(
    mes: date, versoes_conhecidas: dict[str, str], url: str | None = None
) -> EntradaCatalogo:
    """Lê o schema do mês e monta a entrada do catálogo.

    `url` permite apontar para outro local (ex.: arquivo já baixado pela ingestão).
    """
    schema, linhas = ler_schema(url or url_origem(mes))
    colunas = colunas_de(schema)
    schema_hash = calcular_hash(colunas)
    return EntradaCatalogo(
        mes_referencia=mes,
        arquivo=nome_arquivo(mes),
        linhas_arquivo=linhas,
        colunas=colunas,
        schema_hash=schema_hash,
        schema_version=atribuir_versao(schema_hash, versoes_conhecidas),
        catalogado_em=datetime.now(timezone.utc).replace(microsecond=0),
    )


def versoes_do_catalogo(entradas: Iterable[EntradaCatalogo]) -> dict[str, str]:
    """Mapa hash -> versão a partir de um catálogo existente."""
    return {e.schema_hash: e.schema_version for e in entradas}


# ---------------------------------------------------------------- CSV


def _para_linha_csv(entrada: EntradaCatalogo) -> dict[str, str]:
    return {
        "mes_referencia": entrada.mes_referencia.isoformat(),
        "arquivo": entrada.arquivo,
        "linhas_arquivo": str(entrada.linhas_arquivo),
        "n_colunas": str(entrada.n_colunas),
        "schema_hash": entrada.schema_hash,
        "schema_version": entrada.schema_version,
        "colunas": json.dumps(
            [{"nome": c.nome, "tipo": c.tipo} for c in entrada.colunas], ensure_ascii=False
        ),
        "catalogado_em": entrada.catalogado_em.isoformat(),
    }


def _de_linha_csv(linha: dict[str, str]) -> EntradaCatalogo:
    return EntradaCatalogo(
        mes_referencia=date.fromisoformat(linha["mes_referencia"]),
        arquivo=linha["arquivo"],
        linhas_arquivo=int(linha["linhas_arquivo"]),
        colunas=tuple(Coluna(c["nome"], c["tipo"]) for c in json.loads(linha["colunas"])),
        schema_hash=linha["schema_hash"],
        schema_version=linha["schema_version"],
        catalogado_em=datetime.fromisoformat(linha["catalogado_em"]),
    )


def carregar_csv(caminho: Path) -> list[EntradaCatalogo]:
    """Lê o catálogo existente (lista vazia se o arquivo não existir)."""
    if not caminho.exists():
        return []
    with caminho.open(newline="", encoding="utf-8") as arquivo:
        return [_de_linha_csv(linha) for linha in csv.DictReader(arquivo)]


def gravar_csv(caminho: Path, entradas: Iterable[EntradaCatalogo]) -> None:
    """Grava o catálogo completo, ordenado por mês."""
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", newline="", encoding="utf-8") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=CAMPOS_CSV, lineterminator="\n")
        escritor.writeheader()
        for entrada in sorted(entradas, key=lambda e: e.mes_referencia):
            escritor.writerow(_para_linha_csv(entrada))


# ---------------------------------------------------------------- relatório


def gerar_relatorio(
    entradas: Iterable[EntradaCatalogo],
    indisponiveis: list[date],
    falhas: list[tuple[date, str]],
    comando: str,
    gerado_em: datetime,
) -> str:
    """Markdown com as versões de schema do catálogo e o resultado da última execução."""
    ordenadas = sorted(entradas, key=lambda e: e.mes_referencia)
    por_versao: dict[str, list[EntradaCatalogo]] = {}
    for entrada in ordenadas:
        por_versao.setdefault(entrada.schema_version, []).append(entrada)

    linhas = [
        "# Diferenças de schema: NYC Yellow Taxi",
        "",
        "Arquivo gerado por `ingestion/schema_catalog.py`; não editar à mão.",
        "",
        f"- Última execução: `{comando}` em {gerado_em:%Y-%m-%d %H:%M} UTC",
        f"- Meses no catálogo: {len(ordenadas)} ({formatar_faixas(e.mes_referencia for e in ordenadas)})",
        "",
        "## Versões de schema",
        "",
        "Cada versão é um conjunto distinto de nomes e tipos de colunas (sha256 dos pares",
        "`nome:tipo` ordenados; a grafia conta). A numeração só acrescenta: uma versão",
        "nunca é renumerada. As colunas de cada versão estão na coluna `colunas` do",
        f"`{ARQUIVO_CSV}`.",
        "",
        "| Versão | Hash | Colunas | Meses | Linhas (soma) |",
        "|---|---|---:|---|---:|",
    ]
    for versao in sorted(por_versao, key=_numero_versao):
        grupo = por_versao[versao]
        total_linhas = f"{sum(e.linhas_arquivo for e in grupo):,}".replace(",", ".")
        linhas.append(
            f"| {versao} | `{grupo[0].schema_hash[:8]}` | {grupo[0].n_colunas} "
            f"| {formatar_faixas(e.mes_referencia for e in grupo)} | {total_linhas} |"
        )

    linhas += ["", "## Meses indisponíveis e falhas (última execução)", ""]
    if not indisponiveis and not falhas:
        linhas.append("Nenhum.")
    if indisponiveis:
        linhas.append(f"- Indisponíveis na TLC (403/404): {formatar_faixas(indisponiveis)}")
    for mes, mensagem in falhas:
        linhas.append(f"- Falha em {formatar_mes(mes)}: `{mensagem}`")
    return "\n".join(linhas) + "\n"


# ---------------------------------------------------------------- CLI


def _arg_mes(texto: str) -> date:
    try:
        return parse_mes(texto)
    except ValueError as erro:
        raise argparse.ArgumentTypeError(str(erro)) from erro


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.schema_catalog",
        description="Cataloga o schema dos Parquet mensais da TLC lendo só o rodapé.",
    )
    parser.add_argument("--start", type=_arg_mes, required=True, help="primeiro mês (AAAA-MM)")
    parser.add_argument("--end", type=_arg_mes, required=True, help="último mês, inclusivo (AAAA-MM)")
    parser.add_argument("--out", type=Path, default=Path("docs/schema"), help="pasta de saída")
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("--start deve ser anterior ou igual a --end")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    caminho_csv = args.out / ARQUIVO_CSV
    catalogo = {e.mes_referencia: e for e in carregar_csv(caminho_csv)}
    versoes = versoes_do_catalogo(catalogo.values())
    indisponiveis: list[date] = []
    falhas: list[tuple[date, str]] = []

    for mes in iterar_meses(args.start, args.end):
        rotulo = formatar_mes(mes)
        try:
            entrada = catalogar_mes(mes, versoes)
        except MesIndisponivel:
            logger.warning("%s: indisponível na TLC (403/404)", rotulo)
            indisponiveis.append(mes)
            continue
        except Exception as erro:  # um mês com problema não interrompe os demais
            logger.exception("%s: falha ao catalogar", rotulo)
            falhas.append((mes, f"{type(erro).__name__}: {erro}"))
            continue
        catalogo[mes] = entrada
        logger.info(
            "%s: %s linhas, %d colunas, %s (%s)",
            rotulo, f"{entrada.linhas_arquivo:,}", entrada.n_colunas,
            entrada.schema_version, entrada.schema_hash[:8],
        )

    gravar_csv(caminho_csv, catalogo.values())
    comando = (
        f"python -m ingestion.schema_catalog --start {formatar_mes(args.start)} "
        f"--end {formatar_mes(args.end)} --out {args.out}"
    )
    relatorio = gerar_relatorio(
        catalogo.values(), indisponiveis, falhas, comando, datetime.now(timezone.utc)
    )
    (args.out / ARQUIVO_RELATORIO).write_text(relatorio, encoding="utf-8")
    logger.info(
        "catálogo: %d meses em %s; indisponíveis: %d; falhas: %d",
        len(catalogo), caminho_csv, len(indisponiveis), len(falhas),
    )
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
