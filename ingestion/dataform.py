"""Silver, gold e consumo pelo Dataform (definitions/ e includes/ na raiz do repositório).

Com MOTOR_TRANSFORMACAO=dataform, o job carrega o bronze em Python e, no fim, chama a API do
Dataform: compila a branch DATAFORM_GIT_REF (padrão: main) com as variáveis da execução e
roda a invocação com a conta de serviço DATAFORM_SA, esperando o resultado. Com
MOTOR_TRANSFORMACAO=python (padrão, o do lab-da-academy), nada muda: silver e gold seguem
em ingestion/silver_sql.py e ingestion/gold_sql.py.

Variáveis de compilação (includes/variaveis.js): bronze, silver, gold, catalogo (as linhas do
catálogo dos meses a carregar na silver), meses (do gold) e gold_completo.

Trava de bytes: o Dataform não tem maximum_bytes_billed por ação. Por isso, depois de compilar e
antes de criar a invocação, cada ação das tags escolhidas passa por um dry run no BigQuery
(gratuito). Se alguma ler mais que o teto da sua tag, a invocação não é criada e nada é cobrado.
Tetos padrão iguais aos do caminho Python (silver 5 GiB, gold 10 GiB, consumo 1 GiB), trocados
por DATAFORM_TETO_GIB_SILVER, DATAFORM_TETO_GIB_GOLD e DATAFORM_TETO_GIB_CONSUMO.

Uso fora do job (o catálogo vem do CSV do repositório):
    python -m ingestion.dataform --mes 2019-01 --imprimir    # só mostra as variáveis
    python -m ingestion.dataform --mes 2019-01 --estimar     # só mostra os bytes de cada ação
    python -m ingestion.dataform --mes 2019-01               # silver + gold + consumo
    python -m ingestion.dataform --so-gold --mes 2019-01     # gold do mês + consumo
    python -m ingestion.dataform --gold-completo             # reconstrói o gold + consumo
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from ingestion.bigquery_load import GB, TETO_BYTES_GOLD, TETO_BYTES_PADRAO, TETO_BYTES_SILVER
from ingestion.cli import arg_mes, configurar_logging
from ingestion.config import Config, ConfiguracaoInvalida
from ingestion.meses import formatar_mes, validar_escopo
from ingestion.schema_catalog import ARQUIVO_CSV, PASTA_CATALOGO, EntradaCatalogo, carregar_csv

logger = logging.getLogger(__name__)

VARIAVEL_MOTOR = "MOTOR_TRANSFORMACAO"
MOTOR_PYTHON, MOTOR_DATAFORM = "python", "dataform"

# campo do ConfigDataform -> variável de ambiente
VARIAVEIS_DATAFORM = {
    "repositorio": "DATAFORM_REPOSITORIO",  # projects/<projeto>/locations/<região>/repositories/<nome>
    "conta_servico": "DATAFORM_SA",  # e-mail da conta de serviço que executa o Dataform
}
VARIAVEL_GIT_REF = "DATAFORM_GIT_REF"
GIT_REF_PADRAO = "main"

TAG_SILVER, TAG_GOLD, TAG_CONSUMO = "silver", "gold", "consumo"
PREFIXO_ACAO_SILVER = "silver_"

ESPERA_S = 15
LIMITE_S = 50 * 60  # o job tem timeout de 1 h

_EM_ANDAMENTO = {"RUNNING", "CANCELING", "STATE_UNSPECIFIED"}

# Trava de bytes: teto do dry run de cada ação, pela tag dela.
TETOS_PADRAO = {TAG_SILVER: TETO_BYTES_SILVER, TAG_GOLD: TETO_BYTES_GOLD, TAG_CONSUMO: TETO_BYTES_PADRAO}
VARIAVEIS_TETO = {tag: f"DATAFORM_TETO_GIB_{tag.upper()}" for tag in TETOS_PADRAO}


class FalhaDataform(RuntimeError):
    """A compilação ou a execução do Dataform falhou. `acoes`: nome da ação -> motivo."""

    def __init__(self, mensagem: str, acoes: Mapping[str, str] | None = None):
        super().__init__(mensagem)
        self.acoes = dict(acoes or {})


def motor(ambiente: Mapping[str, str] = os.environ) -> str:
    """Motor da transformação: 'python' (padrão) ou 'dataform'."""
    valor = (ambiente.get(VARIAVEL_MOTOR) or MOTOR_PYTHON).strip().lower()
    if valor not in (MOTOR_PYTHON, MOTOR_DATAFORM):
        raise ConfiguracaoInvalida(f"{VARIAVEL_MOTOR} deve ser {MOTOR_PYTHON} ou {MOTOR_DATAFORM}, não {valor!r}")
    return valor


@dataclass(frozen=True)
class ConfigDataform:
    repositorio: str
    conta_servico: str
    git_ref: str = GIT_REF_PADRAO
    tetos: Mapping[str, int] = field(default_factory=lambda: dict(TETOS_PADRAO))  # trava de bytes por tag

    @classmethod
    def do_ambiente(cls, ambiente: Mapping[str, str] = os.environ) -> ConfigDataform:
        faltando = [var for var in VARIAVEIS_DATAFORM.values() if not ambiente.get(var)]
        if faltando:
            raise ConfiguracaoInvalida("com o Dataform, defina também: " + ", ".join(faltando))
        return cls(
            **{campo: ambiente[var] for campo, var in VARIAVEIS_DATAFORM.items()},
            git_ref=ambiente.get(VARIAVEL_GIT_REF) or GIT_REF_PADRAO,
            tetos=tetos(ambiente),
        )


# ---------------------------------------------------------------- variáveis e ações


def entrada_para_variavel(entrada: EntradaCatalogo) -> dict[str, Any]:
    """Linha do catálogo no formato da variável `catalogo` (includes/variaveis.js)."""
    return {
        "mes": entrada.mes_referencia.isoformat(),
        "versao": entrada.schema_version,
        "colunas": [[c.nome, c.tipo] for c in entrada.colunas],
    }


def variaveis(
    config: Config,
    entradas: Iterable[EntradaCatalogo] = (),
    meses_gold: Iterable[date] = (),
    gold_completo: bool = False,
) -> dict[str, str]:
    """Variáveis de compilação: silver dos meses de `entradas`; gold dos `meses_gold` (vazio:
    os mesmos da silver) ou inteiro com `gold_completo`."""
    entradas = sorted(entradas, key=lambda e: e.mes_referencia)
    for entrada in entradas:
        validar_escopo(entrada.mes_referencia)
    meses = sorted(set(meses_gold))
    if meses:
        validar_escopo(meses[0])
    return {
        "bronze": config.dataset_bronze,
        "silver": config.dataset_silver,
        "gold": config.dataset_gold,
        "catalogo": json.dumps([entrada_para_variavel(e) for e in entradas], ensure_ascii=False, separators=(",", ":")),
        "meses": ",".join(m.isoformat() for m in meses),
        "gold_completo": "true" if gold_completo else "false",
    }


def tags(com_silver: bool = True, com_gold: bool = True) -> list[str]:
    """Tags da invocação: silver (meses + conferências), gold e consumo."""
    escolhidas = [TAG_SILVER] if com_silver else []
    return escolhidas + ([TAG_GOLD, TAG_CONSUMO] if com_gold else [])


def nome_acao_silver(mes: date) -> str:
    return f"{PREFIXO_ACAO_SILVER}{mes:%Y_%m}"


def mes_da_acao(nome: str) -> date | None:
    """silver_2019_01 -> 2019-01-01; None para as outras ações."""
    if not nome.startswith(PREFIXO_ACAO_SILVER):
        return None
    try:
        ano, mes = nome.removeprefix(PREFIXO_ACAO_SILVER).split("_")
        return date(int(ano), int(mes), 1)
    except ValueError:
        return None


# ---------------------------------------------------------------- trava de bytes


def tetos(ambiente: Mapping[str, str] = os.environ) -> dict[str, int]:
    """Teto em bytes de cada tag: o padrão ou o valor em GiB da variável de ambiente."""
    resultado = dict(TETOS_PADRAO)
    for tag, variavel in VARIAVEIS_TETO.items():
        texto = (ambiente.get(variavel) or "").strip()
        if not texto:
            continue
        try:
            gib = float(texto.replace(",", "."))
        except ValueError:
            gib = float("nan")
        if not gib > 0:  # recusa também nan
            raise ConfiguracaoInvalida(f"{variavel} deve ser um número de GiB maior que zero, não {texto!r}")
        resultado[tag] = int(gib * GB)
    return resultado


@dataclass(frozen=True)
class Estimativa:
    acao: str
    tag: str
    teto: int
    bytes: int | None  # None: o dry run não conseguiu estimar
    motivo: str = ""

    @property
    def passou(self) -> bool:
        return self.bytes is not None and self.bytes > self.teto


def _sql_e_tags(acao: Any) -> tuple[str, list[str], bool] | None:
    """SQL que a ação roda, as tags e se está desligada; None para declarações."""
    if "relation" in acao:
        r = acao.relation
        return "\n".join([*r.pre_operations, r.select_query, *r.post_operations]), list(r.tags), r.disabled
    if "operations" in acao:
        o = acao.operations
        return "\n".join(o.queries), list(o.tags), o.disabled
    if "assertion" in acao:
        a = acao.assertion
        return a.select_query, list(a.tags), a.disabled
    return None


def _so_comentarios(trecho: str) -> bool:
    return all(not linha.strip() or linha.strip().startswith("--") for linha in trecho.splitlines())


def partes_para_estimar(sql: str) -> list[str]:
    """Separa o script nos trechos que o dry run estima direito.

    O dry run de um script com vários comandos não soma os comandos de forma confiável: o gold
    incremental começa com dois ASSERT (só metadados) e o dry run do script inteiro dava 0 bytes,
    contra 0,67 GiB do bloco da transação (2019-01). Quando há
    comandos antes do bloco BEGIN ... END de nível superior (linha só com BEGIN), o trecho de
    antes e o bloco são estimados separados e somados. Sem isso, o script vai inteiro.
    """
    linhas = sql.splitlines()
    for i, linha in enumerate(linhas):
        if linha.strip().upper() == "BEGIN" and not linha[:1].isspace():
            antes, bloco = "\n".join(linhas[:i]), "\n".join(linhas[i:])
            return [bloco] if _so_comentarios(antes) else [antes, bloco]
    return [sql]


def estimar(
    cliente: Any,
    cliente_bq: Any,
    compilacao: str,
    tags_invocacao: Sequence[str],
    tetos_por_tag: Mapping[str, int],
    localizacao: str,
) -> list[Estimativa]:
    """Dry run de cada ação ligada das tags da invocação (não cobra nada).

    Ação que lê uma tabela criada nesta mesma execução (1ª montagem da silver ou do gold) não
    tem como ser estimada: fica sem bytes, com o motivo, e não bloqueia.
    """
    from google.api_core.exceptions import GoogleAPICallError
    from google.cloud import bigquery, dataform_v1

    estimativas = []
    pedido = dataform_v1.QueryCompilationResultActionsRequest(name=compilacao)
    for acao in cliente.query_compilation_result_actions(request=pedido):
        lido = _sql_e_tags(acao)
        if lido is None:
            continue
        sql, tags_acao, desligada = lido
        tag = next((t for t in tags_acao if t in tags_invocacao), None)
        if desligada or tag is None:
            continue
        teto = tetos_por_tag.get(tag, TETO_BYTES_PADRAO)
        try:
            total = 0
            for parte in partes_para_estimar(sql):
                job = cliente_bq.query(
                    parte, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False), location=localizacao
                )
                total += int(job.total_bytes_processed or 0)
            estimativas.append(Estimativa(acao.target.name, tag, teto, total))
        except GoogleAPICallError as erro:
            motivo = getattr(erro, "message", None) or str(erro)
            estimativas.append(Estimativa(acao.target.name, tag, teto, None, motivo[:300]))
    return estimativas


def _gib(valor: int) -> str:
    return f"{valor / GB:.3f} GiB"


def conferir_tetos(estimativas: Sequence[Estimativa]) -> None:
    """Registra as estimativas e levanta FalhaDataform se alguma passar do teto."""
    for e in estimativas:
        if e.bytes is None:
            logger.warning("dataform: %s (%s): sem estimativa (%s)", e.acao, e.tag, e.motivo)
        else:
            logger.info("dataform: %s (%s): %s de %s", e.acao, e.tag, _gib(e.bytes), _gib(e.teto))
    total = sum(e.bytes or 0 for e in estimativas)
    logger.info("dataform: total estimado %s em %d ações", _gib(total), len(estimativas))
    acima = {e.acao: f"leria {_gib(e.bytes)}, teto {_gib(e.teto)} ({VARIAVEIS_TETO.get(e.tag, '')})" for e in estimativas if e.passou}
    if acima:
        resumo = "; ".join(f"{nome}: {motivo}" for nome, motivo in acima.items())
        raise FalhaDataform(f"trava de bytes: invocação não criada; {resumo}"[:2000])


# ---------------------------------------------------------------- API


def _cliente() -> Any:
    from google.cloud import dataform_v1  # só no caminho Dataform

    return dataform_v1.DataformClient()


def executar(
    config: Config,
    config_df: ConfigDataform,
    vars_compilacao: Mapping[str, str],
    tags_invocacao: Sequence[str],
    *,
    cliente: Any = None,
    cliente_bq: Any = None,
    tetos_por_tag: Mapping[str, int] | None = None,
    so_estimar: bool = False,
    esperar: Callable[[float], None] = time.sleep,
    espera_s: float = ESPERA_S,
    limite_s: float = LIMITE_S,
) -> list[Estimativa]:
    """Compila, confere a trava de bytes, roda e espera a invocação; devolve as estimativas.

    Levanta FalhaDataform se a compilação falhar, se alguma ação passar do teto (aí a invocação
    nem é criada) ou se a invocação falhar. Com `so_estimar`, para depois das estimativas.
    """
    from google.cloud import bigquery, dataform_v1

    cliente = cliente or _cliente()
    cliente_bq = cliente_bq or bigquery.Client(project=config.projeto, location=config.localizacao)
    tetos_por_tag = config_df.tetos if tetos_por_tag is None else tetos_por_tag
    compilacao = cliente.create_compilation_result(
        parent=config_df.repositorio,
        compilation_result=dataform_v1.CompilationResult(
            git_commitish=config_df.git_ref,
            code_compilation_config=dataform_v1.CodeCompilationConfig(
                default_database=config.projeto,
                default_location=config.localizacao,
                vars=dict(vars_compilacao),
            ),
        ),
    )
    erros = [f"{e.path}: {e.message}" for e in compilacao.compilation_errors]
    if erros:
        raise FalhaDataform("compilação do Dataform falhou: " + "; ".join(erros)[:1500])
    logger.info("dataform: compilação %s (%s)", compilacao.name, config_df.git_ref)

    estimativas = estimar(cliente, cliente_bq, compilacao.name, tags_invocacao, tetos_por_tag, config.localizacao)
    if so_estimar:
        return estimativas
    conferir_tetos(estimativas)

    invocacao = cliente.create_workflow_invocation(
        parent=config_df.repositorio,
        workflow_invocation=dataform_v1.WorkflowInvocation(
            compilation_result=compilacao.name,
            invocation_config=dataform_v1.InvocationConfig(
                included_tags=list(tags_invocacao), service_account=config_df.conta_servico
            ),
        ),
    )
    logger.info("dataform: invocação %s, tags %s", invocacao.name, ", ".join(tags_invocacao))

    decorrido = 0.0
    while invocacao.state.name in _EM_ANDAMENTO:
        if decorrido >= limite_s:
            raise FalhaDataform(f"invocação {invocacao.name} não terminou em {limite_s:.0f} s")
        esperar(espera_s)
        decorrido += espera_s
        invocacao = cliente.get_workflow_invocation(name=invocacao.name)

    if invocacao.state.name != "SUCCEEDED":
        acoes = {
            acao.target.name: acao.failure_reason or acao.state.name
            for acao in cliente.query_workflow_invocation_actions(
                request=dataform_v1.QueryWorkflowInvocationActionsRequest(name=invocacao.name)
            )
            if acao.state.name in ("FAILED", "CANCELLED")
        }
        resumo = "; ".join(f"{nome}: {motivo}" for nome, motivo in acoes.items())
        raise FalhaDataform(f"invocação {invocacao.name} terminou em {invocacao.state.name}: {resumo}"[:2000], acoes)
    logger.info("dataform: invocação %s concluída", invocacao.name)
    return estimativas


# ---------------------------------------------------------------- CLI


@dataclass
class _Pedido:
    entradas: list[EntradaCatalogo] = field(default_factory=list)
    meses_gold: list[date] = field(default_factory=list)


def _pedido(args: argparse.Namespace) -> _Pedido:
    if args.so_gold or args.gold_completo and not args.mes:
        return _Pedido(meses_gold=list(args.mes or []))
    catalogo = {e.mes_referencia: e for e in carregar_csv(args.catalogo)}
    faltando = [formatar_mes(m) for m in args.mes if m not in catalogo]
    if faltando:
        raise ValueError(f"fora de {args.catalogo}: {', '.join(faltando)} (rode o catálogo antes)")
    return _Pedido(entradas=[catalogo[m] for m in sorted(set(args.mes))])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ingestion.dataform", description=__doc__.split("\n")[0])
    parser.add_argument("--mes", type=arg_mes, action="append", metavar="AAAA-MM", help="pode repetir")
    parser.add_argument("--so-gold", action="store_true", help="não refaz a silver: só o gold dos meses e o consumo")
    parser.add_argument("--gold-completo", action="store_true", help="reconstrói o gold inteiro a partir da silver")
    parser.add_argument("--imprimir", action="store_true", help="só imprime as variáveis de compilação (JSON)")
    parser.add_argument("--estimar", action="store_true", help="compila e mostra os bytes de cada ação (dry run), sem rodar")
    parser.add_argument("--catalogo", type=Path, default=PASTA_CATALOGO / ARQUIVO_CSV, help="CSV do catálogo")
    args = parser.parse_args(argv)
    if not args.mes and not args.gold_completo:
        parser.error("informe --mes (pode repetir) ou --gold-completo")
    if args.so_gold and args.gold_completo:
        parser.error("--so-gold não combina com --gold-completo")
    configurar_logging()
    try:
        config = Config.do_ambiente()
        pedido = _pedido(args)
        vars_compilacao = variaveis(config, pedido.entradas, pedido.meses_gold, args.gold_completo)
        if args.imprimir:
            sys.stdout.write(json.dumps(vars_compilacao, ensure_ascii=False, indent=2) + "\n")
            return 0
        estimativas = executar(
            config, ConfigDataform.do_ambiente(), vars_compilacao, tags(com_silver=bool(pedido.entradas)),
            so_estimar=args.estimar,
        )
        if args.estimar:
            for e in estimativas:
                quanto = _gib(e.bytes) if e.bytes is not None else f"sem estimativa ({e.motivo})"
                marca = "  ACIMA DO TETO" if e.passou else ""
                sys.stdout.write(f"{e.acao:<28} {e.tag:<8} {quanto:<14} teto {_gib(e.teto)}{marca}\n")
            return 1 if any(e.passou for e in estimativas) else 0
    except (ConfiguracaoInvalida, FalhaDataform, ValueError) as erro:
        logger.error("%s", erro)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
