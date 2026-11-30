from pathlib import Path

import pytest

from ingestion.sql import renderizar, renderizar_arquivo, valores_do_ambiente

RAIZ = Path(__file__).resolve().parents[1]
VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}


def test_renderizar_troca_placeholders():
    assert renderizar("SELECT * FROM `${project}.${silver}.t`", VALORES) == "SELECT * FROM `p.s.t`"


def test_renderizar_placeholder_sem_valor():
    with pytest.raises(ValueError, match="BQ_DATASET_GOLD"):
        renderizar("SELECT 1 FROM `${gold}.t`", {"project": "p"})


def test_valores_do_ambiente():
    ambiente = {"GCP_PROJECT_ID": "p", "BQ_DATASET_SILVER": "s", "OUTRA": "x"}
    assert valores_do_ambiente(ambiente) == {"project": "p", "silver": "s"}


@pytest.mark.parametrize("arquivo", sorted((RAIZ / "transformations").rglob("*.sql")), ids=lambda p: p.name)
def test_arquivos_sql_renderizam_sem_sobra(arquivo):
    sql = renderizar_arquivo(arquivo, VALORES)
    assert "${" not in sql
