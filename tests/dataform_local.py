"""Compila o projeto do Dataform (definitions/, includes/) com a CLI e roda o SQL compilado
no BigQuery local dos testes (DuckDB), no lugar da API do Dataform.

A CLI vem do npm: npm install -g @dataform/cli@3.2.1. Sem ela no PATH, os testes que a usam
são pulados (marca `precisa_cli`).
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

RAIZ = Path(__file__).resolve().parents[1]
CLI = shutil.which("dataform")
precisa_cli = pytest.mark.skipif(CLI is None, reason="CLI do Dataform fora do PATH (npm i -g @dataform/cli@3.2.1)")


def _yaml(projeto: str, vars_compilacao: Mapping[str, str]) -> str:
    linhas = [
        f"defaultProject: {projeto}",
        "defaultLocation: us-central1",
        f"defaultDataset: {vars_compilacao.get('silver', 's')}",
        "defaultAssertionDataset: conferencias",
        "dataformCoreVersion: 3.2.1",
        "vars:",
    ]
    linhas += [f"  {chave}: {json.dumps(valor, ensure_ascii=False)}" for chave, valor in vars_compilacao.items()]
    return "\n".join(linhas) + "\n"


_CACHE: dict[str, dict[str, Any]] = {}


def compilar(vars_compilacao: Mapping[str, str], pasta: Path, projeto: str = "p") -> dict[str, Any]:
    """`dataform compile --json` de uma cópia do projeto com as variáveis dadas (com cache)."""
    chave = hashlib.sha256(json.dumps([projeto, dict(vars_compilacao)], sort_keys=True).encode()).hexdigest()[:16]
    if chave in _CACHE:
        return _CACHE[chave]
    destino = pasta / f"dataform_{chave}"
    shutil.rmtree(destino, ignore_errors=True)
    destino.mkdir(parents=True)
    for nome in ("definitions", "includes"):
        shutil.copytree(RAIZ / nome, destino / nome)
    (destino / "workflow_settings.yaml").write_text(_yaml(projeto, vars_compilacao), encoding="utf-8")
    saida = subprocess.run([CLI, "compile", "--json"], cwd=destino, capture_output=True, text=True, timeout=300)
    assert saida.returncode == 0, saida.stdout + saida.stderr
    compilado = json.loads(saida.stdout)
    assert not compilado.get("graphErrors", {}).get("compilationErrors"), compilado["graphErrors"]
    _CACHE[chave] = compilado
    return compilado


def acoes(compilado: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Nome da ação -> ação compilada (tabelas, operações e conferências)."""
    todas = [*compilado.get("tables", []), *compilado.get("operations", []), *compilado.get("assertions", [])]
    return {a["target"]["name"]: a for a in todas}


def sql(acao: Mapping[str, Any]) -> str:
    return "\n".join(acao["queries"]) if "queries" in acao else acao["query"]


def ordem(compilado: Mapping[str, Any], tags: Sequence[str]) -> list[dict[str, Any]]:
    """Ações das tags, ligadas, em ordem de dependência (como a invocação do Dataform)."""
    todas = acoes(compilado)
    escolhidas = {n: a for n, a in todas.items() if set(a.get("tags", [])) & set(tags) and not a.get("disabled")}
    feitas: list[str] = []

    def visitar(nome: str, caminho: tuple[str, ...] = ()) -> None:
        assert nome not in caminho, f"ciclo: {caminho + (nome,)}"
        if nome in feitas or nome not in escolhidas:
            return
        for dependencia in escolhidas[nome].get("dependencyTargets", []):
            visitar(dependencia["name"], caminho + (nome,))
        feitas.append(nome)

    for nome in sorted(escolhidas):
        visitar(nome)
    return [escolhidas[n] for n in feitas]
