"""O Terraform (infra/) passa ao job as mesmas variáveis que a ingestão e o deploy usam."""

import re
from pathlib import Path

from ingestion.config import VARIAVEIS
from ingestion.dataform import VARIAVEIS_DATAFORM, VARIAVEL_MOTOR

INFRA = Path(__file__).resolve().parents[1] / "infra"
CONFIG = Path(__file__).resolve().parents[1] / "config"


def test_job_recebe_todas_as_variaveis_da_ingestao():
    nomes = re.findall(r'name\s*=\s*"([A-Z_]+)"', (INFRA / "job.tf").read_text())
    assert sorted(nomes) == sorted([*VARIAVEIS.values(), VARIAVEL_MOTOR, *VARIAVEIS_DATAFORM.values()])


def test_dataform_usa_o_dataset_das_conferencias_do_projeto():
    padrao = re.search(r'variable "dataset_conferencias".*?default\s*=\s*"(\w+)"', (INFRA / "variables.tf").read_text(), re.S)
    settings = (INFRA.parent / "workflow_settings.yaml").read_text()
    assert f"defaultAssertionDataset: {padrao.group(1)}" in settings


def test_token_do_github_nao_entra_no_terraform():
    texto = (INFRA / "dataform.tf").read_text()
    assert "google_secret_manager_secret_version" not in texto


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


def test_tetos_do_dataform_no_terraform_iguais_aos_padroes():
    from ingestion.dataform import TETOS_PADRAO, VARIAVEIS_TETO

    bloco = (INFRA / "variables.tf").read_text().split('variable "dataform_teto_gib"')[1]
    padrao = dict(re.findall(r"^\s+(\w+)\s+=\s+(\d+)$", bloco.split("validation")[0], re.M))
    assert {tag: int(gib) * 1024**3 for tag, gib in padrao.items()} == TETOS_PADRAO
    assert 'name  = "DATAFORM_TETO_GIB_${upper(env.key)}"' in (INFRA / "job.tf").read_text()
    assert set(VARIAVEIS_TETO.values()) == {f"DATAFORM_TETO_GIB_{tag.upper()}" for tag in padrao}
