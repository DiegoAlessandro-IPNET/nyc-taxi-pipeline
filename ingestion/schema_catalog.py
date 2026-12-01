"""Passo 0: catálogo de schemas dos Parquet mensais da TLC.

Lê só o rodapé (metadados) de cada arquivo via HTTP, com requisições Range,
sem baixar os dados. Gera:
  - <out>/catalogo_schemas.csv: 1 linha por mês (mesmos campos da tabela
    diego_bronze.catalogo_schemas), com upsert por mês;
  - <out>/diferencas.md: versões de schema, diferenças entre versões consecutivas e
    grafias/tipos de cada coluna por período.

Uso:
    python -m ingestion.schema_catalog --start 2023-01 --end 2024-12 --out docs/schema/

A ingestão reaproveita `catalogar_mes` para gravar o catálogo no BigQuery.

Ferramenta de diagnóstico: aceita meses anteriores a 2011-01 (fora do escopo do
pipeline), só com um aviso no log. Para estudar 2009-2010, use outra pasta em --out,
para não misturar com docs/schema/.
"""

from __future__ import annotations

import argparse
import csv
import functools
import hashlib
import json
import logging
import re
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import aiohttp
import fsspec
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.cli import arg_mes, configurar_logging
from ingestion.download import confirmar_indisponivel
from ingestion.log import agora, descrever_erro
from ingestion.meses import (
    PRIMEIRO_MES_SUPORTADO,
    STATUS_INDISPONIVEL,
    USER_AGENT,
    MesIndisponivel,
    OrigemBloqueada,
    formatar_faixas,
    formatar_mes,
    iterar_meses,
    nome_arquivo,
    url_origem,
)
from ingestion.retry import repetir

logger = logging.getLogger(__name__)

TIMEOUT_HTTP_S = 60
# Sem bloco pequeno, o fsspec leria blocos de 5 MB; o rodapé tem poucos KB.
BLOCO_LEITURA_BYTES = 64 * 1024
# A CDN da TLC bloqueia o IP (403 em tudo, por alguns minutos) depois de uma rajada de
# requisições: ~160 meses lidos em 2,5 min já bastaram. Com a pausa, 190 meses levam ~13 min.
PAUSA_ENTRE_MESES_S = 3.0

PASTA_CATALOGO = Path("docs/schema")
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


_ERROS_DE_LEITURA = (aiohttp.ClientError, TimeoutError, OSError)


def _ler_rodape(url: str) -> tuple[pa.Schema, int]:
    try:
        if url.startswith(("http://", "https://")):
            with _sistema_http().open(url, "rb", block_size=BLOCO_LEITURA_BYTES, cache_type="bytes") as f:
                metadados = pq.read_metadata(f)
        else:
            metadados = pq.read_metadata(url)
    except _ERROS_DE_LEITURA as erro:
        if eh_indisponivel(erro):
            raise MesIndisponivel(url) from erro
        raise
    return metadados.schema.to_arrow_schema(), metadados.num_rows


def ler_schema(url: str) -> tuple[pa.Schema, int]:
    """Schema Arrow e nº de linhas de um Parquet, lendo só o rodapé.

    Aceita URL HTTP(S) ou caminho local. Levanta MesIndisponivel em 403/404 (ou
    OrigemBloqueada, se o arquivo de controle da CDN também falhar) e repete
    (retry.repetir) em erros de rede/5xx.
    """
    try:
        return repetir(lambda: _ler_rodape(url), lambda erro: isinstance(erro, _ERROS_DE_LEITURA), url)
    except MesIndisponivel:
        if url.startswith(("http://", "https://")):
            confirmar_indisponivel(url)
        raise


# ---------------------------------------------------------------- catálogo


_NAO_ALFANUMERICO = re.compile(r"[^a-z0-9]")


def normalizar_nome(nome: str) -> str:
    """Chave para comparar nomes de coluna: minúsculas, sem `_` nem outros símbolos.

    Ex.: 'Airport_fee', 'airport_fee' e 'AIRPORT FEE' viram 'airportfee'. O catálogo e o
    hash guardam o nome exato; a normalização só serve para casar colunas.
    """
    return _NAO_ALFANUMERICO.sub("", nome.lower())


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
    """Lê o schema do mês (por padrão, na CDN da TLC) e monta a entrada do catálogo."""
    schema, linhas = ler_schema(url or url_origem(mes))
    return entrada_do_schema(mes, schema, linhas, versoes_conhecidas)


def entrada_do_schema(
    mes: date, schema: pa.Schema, linhas: int, versoes_conhecidas: dict[str, str]
) -> EntradaCatalogo:
    """Monta a entrada do catálogo a partir de um schema já lido.

    A ingestão usa esta função com o rodapé do arquivo que ela mesma baixou
    (pq.read_metadata), sem ler o rodapé de novo.
    """
    colunas = colunas_de(schema)
    schema_hash = calcular_hash(colunas)
    return EntradaCatalogo(
        mes_referencia=mes,
        arquivo=nome_arquivo(mes),
        linhas_arquivo=linhas,
        colunas=colunas,
        schema_hash=schema_hash,
        schema_version=atribuir_versao(schema_hash, versoes_conhecidas),
        catalogado_em=agora().replace(microsecond=0),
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


def _tipo_legivel(tipo: str) -> str:
    return "null (vazia)" if tipo == "null" else tipo


def diferencas_entre(antes: Iterable[Coluna], depois: Iterable[Coluna]) -> list[str]:
    """Mudanças de um schema para outro, casando as colunas pelo nome normalizado."""
    velhas = {normalizar_nome(c.nome): c for c in antes}
    novas = {normalizar_nome(c.nome): c for c in depois}
    mudancas: list[str] = []
    for chave in [*velhas, *(k for k in novas if k not in velhas)]:
        velha, nova = velhas.get(chave), novas.get(chave)
        if nova is None:
            mudancas.append(f"sai `{velha.nome}` ({_tipo_legivel(velha.tipo)})")
        elif velha is None:
            mudancas.append(f"entra `{nova.nome}` ({_tipo_legivel(nova.tipo)})")
        else:
            if velha.nome != nova.nome:
                mudancas.append(f"grafia `{velha.nome}` → `{nova.nome}`")
            if velha.tipo != nova.tipo:
                mudancas.append(f"`{nova.nome}`: {_tipo_legivel(velha.tipo)} → {_tipo_legivel(nova.tipo)}")
    return mudancas


def _secao_diferencas(por_versao: dict[str, list[EntradaCatalogo]]) -> list[str]:
    linhas = [
        "## Diferenças entre versões",
        "",
        "Cada versão comparada com a anterior na numeração, casando as colunas pelo nome",
        "normalizado (minúsculas, sem `_`), como a silver faz. `null (vazia)` é uma coluna",
        "sem nenhum valor no mês (tipo Arrow `null`).",
        "",
    ]
    versoes = sorted(por_versao, key=_numero_versao)
    for anterior, atual in zip(versoes, versoes[1:]):
        mudancas = diferencas_entre(por_versao[anterior][0].colunas, por_versao[atual][0].colunas)
        linhas.append(f"- **{anterior} → {atual}:** " + ("; ".join(mudancas) or "nenhuma"))
    return linhas


def _por_periodo(valores: dict[str, list[date]]) -> str:
    return "<br>".join(f"{valor}: {formatar_faixas(meses)}" for valor, meses in valores.items())


def _secao_colunas(entradas: list[EntradaCatalogo]) -> list[str]:
    grafias: dict[str, dict[str, list[date]]] = {}
    tipos: dict[str, dict[str, list[date]]] = {}
    for entrada in entradas:
        for coluna in entrada.colunas:
            chave = normalizar_nome(coluna.nome)
            grafias.setdefault(chave, {}).setdefault(coluna.nome, []).append(entrada.mes_referencia)
            tipos.setdefault(chave, {}).setdefault(_tipo_legivel(coluna.tipo), []).append(entrada.mes_referencia)
    todos = [e.mes_referencia for e in entradas]
    linhas = [
        "## Colunas por período",
        "",
        "Uma linha por coluna (nome normalizado), com as grafias e os tipos de cada período.",
        "",
        "| Coluna | Grafias | Tipos | Ausente em |",
        "|---|---|---|---|",
    ]
    for chave in grafias:
        presentes = {m for meses in grafias[chave].values() for m in meses}
        ausente = [m for m in todos if m not in presentes]
        linhas.append(
            f"| `{chave}` | {_por_periodo(grafias[chave])} | {_por_periodo(tipos[chave])} "
            f"| {formatar_faixas(ausente) if ausente else '–'} |"
        )
    return linhas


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

    linhas += ["", *_secao_diferencas(por_versao), "", *_secao_colunas(ordenadas)]
    linhas += ["", "## Meses indisponíveis e falhas (última execução)", ""]
    if not indisponiveis and not falhas:
        linhas.append("Nenhum.")
    if indisponiveis:
        linhas.append(f"- Indisponíveis na TLC (403/404): {formatar_faixas(indisponiveis)}")
    for mes, mensagem in falhas:
        linhas.append(f"- Falha em {formatar_mes(mes)}: `{mensagem}`")
    return "\n".join(linhas) + "\n"


# ---------------------------------------------------------------- CLI


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.schema_catalog",
        description="Cataloga o schema dos Parquet mensais da TLC lendo só o rodapé.",
    )
    parser.add_argument("--start", type=arg_mes, required=True, help="primeiro mês (AAAA-MM)")
    parser.add_argument("--end", type=arg_mes, required=True, help="último mês, inclusivo (AAAA-MM)")
    parser.add_argument("--out", type=Path, default=PASTA_CATALOGO, help="pasta de saída")
    parser.add_argument(
        "--pausa", type=float, default=PAUSA_ENTRE_MESES_S,
        help=f"segundos entre meses (padrão {PAUSA_ENTRE_MESES_S:g}); a CDN da TLC bloqueia rajadas",
    )
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("--start deve ser anterior ou igual a --end")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configurar_logging()
    if args.start < PRIMEIRO_MES_SUPORTADO:
        logger.warning(
            "meses antes de %s estão fora do escopo do pipeline: catalogados só para diagnóstico",
            formatar_mes(PRIMEIRO_MES_SUPORTADO),
        )

    caminho_csv = args.out / ARQUIVO_CSV
    catalogo = {e.mes_referencia: e for e in carregar_csv(caminho_csv)}
    versoes = versoes_do_catalogo(catalogo.values())
    indisponiveis: list[date] = []
    falhas: list[tuple[date, str]] = []

    meses = list(iterar_meses(args.start, args.end))
    for posicao, mes in enumerate(meses):
        rotulo = formatar_mes(mes)
        if posicao and args.pausa > 0:
            time.sleep(args.pausa)
        try:
            entrada = catalogar_mes(mes, versoes)
        except MesIndisponivel:
            logger.warning("%s: indisponível na TLC (403/404)", rotulo)
            indisponiveis.append(mes)
            continue
        except OrigemBloqueada as erro:  # insistir só prolongaria o bloqueio
            restantes = meses[posicao + 1 :]
            mensagem = descrever_erro(erro)
            if restantes:
                mensagem += f" (catálogo interrompido; não lidos: {formatar_faixas(restantes)})"
            logger.error("%s: %s", rotulo, mensagem)
            falhas.append((mes, mensagem))
            break
        except Exception as erro:  # um mês com problema não interrompe os demais
            logger.exception("%s: falha ao catalogar", rotulo)
            falhas.append((mes, descrever_erro(erro)))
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
        catalogo.values(), indisponiveis, falhas, comando, agora()
    )
    (args.out / ARQUIVO_RELATORIO).write_text(relatorio, encoding="utf-8")
    logger.info(
        "catálogo: %d meses em %s; indisponíveis: %d; falhas: %d",
        len(catalogo), caminho_csv, len(indisponiveis), len(falhas),
    )
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
