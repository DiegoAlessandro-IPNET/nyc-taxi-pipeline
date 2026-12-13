"""O Terraform (infra/) passa ao job as mesmas variáveis que a ingestão e o deploy usam."""

import re
from pathlib import Path

from ingestion.config import VARIAVEIS

INFRA = Path(__file__).resolve().parents[1] / "infra"
CONFIG = Path(__file__).resolve().parents[1] / "config"


def test_job_recebe_todas_as_variaveis_da_ingestao():
    nomes = re.findall(r'name\s*=\s*"([A-Z_]+)"', (INFRA / "job.tf").read_text())
    assert sorted(nomes) == sorted(VARIAVEIS.values())


def test_saida_config_env_tem_as_variaveis_do_deploy():
    bloco = (INFRA / "outputs.tf").read_text().split('output "config_env"')[1]
    gerados = re.findall(r"^\s+([A-Z_]+)=", bloco, re.M)
    lab = [x.split("=")[0] for x in (CONFIG / "lab.env").read_text().splitlines() if x and not x.startswith("#")]
    assert gerados == lab


def test_dados_nao_sao_apagados_pelo_destroy():
    texto = (INFRA / "main.tf").read_text()
    assert "force_destroy               = false" in texto
    assert "delete_contents_on_destroy = false" in texto
    assert "default_table_expiration_ms" not in texto
