"""Configuração da ingestão, lida das variáveis de ambiente (nunca fixa no código).

Fonte única dos nomes das variáveis e dos placeholders ${...} dos arquivos SQL.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

# campo do Config -> variável de ambiente
VARIAVEIS = {
    "projeto": "GCP_PROJECT_ID",
    "bucket": "GCS_BUCKET",
    "dataset_bronze": "BQ_DATASET_BRONZE",
    "dataset_silver": "BQ_DATASET_SILVER",
    "dataset_gold": "BQ_DATASET_GOLD",
    "localizacao": "BQ_LOCATION",
}

# placeholder nos arquivos SQL -> campo do Config
PLACEHOLDERS_SQL = {
    "project": "projeto",
    "bronze": "dataset_bronze",
    "silver": "dataset_silver",
    "gold": "dataset_gold",
}


class ConfiguracaoInvalida(Exception):
    """Falta alguma variável de ambiente obrigatória."""


@dataclass(frozen=True)
class Config:
    projeto: str
    bucket: str
    dataset_bronze: str
    dataset_silver: str
    dataset_gold: str
    localizacao: str

    @classmethod
    def do_ambiente(cls, ambiente: Mapping[str, str] = os.environ) -> Config:
        faltando = [var for var in VARIAVEIS.values() if not ambiente.get(var)]
        if faltando:
            raise ConfiguracaoInvalida("defina as variáveis de ambiente: " + ", ".join(faltando))
        return cls(**{campo: ambiente[var] for campo, var in VARIAVEIS.items()})

    def valores_sql(self) -> dict[str, str]:
        """Valores dos placeholders ${project}, ${bronze}, ${silver} e ${gold}."""
        return {chave: getattr(self, campo) for chave, campo in PLACEHOLDERS_SQL.items()}
