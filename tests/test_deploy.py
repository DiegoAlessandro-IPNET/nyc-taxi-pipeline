"""Testes do scripts/deploy.sh e da imagem, com gcloud e docker falsos (sem GCP nem Docker)."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
SCRIPT = RAIZ / "scripts/deploy.sh"
IMAGEM = "us-central1-docker.pkg.dev/lab-da-academy/diego-nyc-taxi/pipeline"
JOB = "diego-nyc-taxi-pipeline"


@pytest.fixture
def deploy(tmp_path):
    """Roda o script numa cópia do repo com gcloud/docker/git falsos que registram as chamadas."""
    (tmp_path / "bin").mkdir()
    (tmp_path / "repo/scripts").mkdir(parents=True)
    script = tmp_path / "repo/scripts/deploy.sh"
    script.write_bytes(SCRIPT.read_bytes())
    shutil.copytree(RAIZ / "config", tmp_path / "repo/config")
    registro = tmp_path / "chamadas.txt"
    registro.touch()
    falsos = {
        "gcloud": 'if [ "$1 $2" = "config get-value" ]; then echo "$PROJETO_ATIVO"; exit; fi\necho "gcloud $*" >> "$ARQUIVO_CHAMADAS"',
        "docker": 'echo "docker $*" >> "$ARQUIVO_CHAMADAS"',
        "git": 'case "$1" in rev-parse) echo abc123def456;; status) printf "%s" "$SUJO";; esac',
    }
    for nome, corpo in falsos.items():
        arquivo = tmp_path / "bin" / nome
        arquivo.write_text(f"#!/bin/bash\n{corpo}\n")
        arquivo.chmod(0o755)

    def rodar(*args, entrada="", **ambiente):
        ambiente = {"PROJETO_ATIVO": "lab-da-academy", "SUJO": "", "ARQUIVO_CHAMADAS": str(registro), **ambiente}
        resultado = subprocess.run(
            ["bash", str(script), *args], input=entrada, text=True, capture_output=True, check=False,
            env={"PATH": f"{tmp_path}/bin:{os.environ['PATH']}", **ambiente},
        )
        return resultado, registro.read_text().splitlines()

    rodar.config = tmp_path / "repo/config"
    return rodar


def test_deploy_faz_build_push_e_update_da_mesma_tag(deploy):
    resultado, chamadas = deploy("deploy", SIM="1")
    assert resultado.returncode == 0, resultado.stderr
    build, push, update = chamadas
    assert build == f"docker build --platform linux/amd64 -f ingestion/Dockerfile -t {IMAGEM}:abc123def456 ."
    assert push == f"docker push {IMAGEM}:abc123def456"
    assert update.startswith(f"gcloud run jobs update {JOB} --project=lab-da-academy --region=us-central1 --image={IMAGEM}:abc123def456 ")
    assert "--max-retries=0" in update and "--task-timeout=3600s" in update


def test_update_passa_todas_as_variaveis_da_ingestao(deploy):
    from ingestion.config import VARIAVEIS

    _, [update] = deploy("update", SIM="1")
    pares = dict(par.split("=") for par in re.search(r"--update-env-vars=(\S+)", update).group(1).split(","))
    assert set(pares) == set(VARIAVEIS.values())
    assert pares["GCP_PROJECT_ID"] == "lab-da-academy" and pares["GCS_BUCKET"] == "diego-nyc-taxi"


def test_execute_com_e_sem_meses(deploy):
    base = f"gcloud run jobs execute {JOB} --project=lab-da-academy --region=us-central1 --wait"
    _, chamadas = deploy("execute", SIM="1")
    assert chamadas == [base]
    _, chamadas = deploy("execute", "2022-01", "2022-01", SIM="1")
    assert chamadas[-1] == f"{base} --args=--start=2022-01,--end=2022-01"


@pytest.mark.parametrize("args", [["2022-01"], ["2022-13", "2022-12"], ["2022-01", "x; rm -rf ."], ["a", "b", "c"]])
def test_execute_recusa_meses_invalidos(deploy, args):
    resultado, chamadas = deploy("execute", *args, SIM="1")
    assert resultado.returncode == 1 and chamadas == []


@pytest.mark.parametrize("comando", ["login", "push", "update", "execute"])
def test_recusa_outro_projeto(deploy, comando):
    resultado, chamadas = deploy(comando, SIM="1", PROJETO_ATIVO="outro-projeto")
    assert resultado.returncode == 1 and chamadas == []
    assert "outro-projeto" in resultado.stderr


@pytest.mark.parametrize("comando", ["build", "push", "update"])
def test_recusa_mudanca_sem_commit(deploy, comando):
    resultado, chamadas = deploy(comando, SIM="1", SUJO=" M ingestion/main.py")
    assert resultado.returncode == 1 and chamadas == []


@pytest.mark.parametrize("comando", ["push", "update", "execute"])
@pytest.mark.parametrize("resposta", ["", "nao\n", "s\n"])
def test_sem_confirmacao_nao_faz_nada(deploy, comando, resposta):
    resultado, chamadas = deploy(comando, entrada=resposta)
    assert resultado.returncode != 0 and chamadas == []


def test_dry_run_so_mostra(deploy):
    resultado, chamadas = deploy("deploy", DRY_RUN="1")
    assert resultado.returncode == 0 and chamadas == []
    assert resultado.stdout.count("\n+ ") + resultado.stdout.startswith("+ ") == 3


@pytest.mark.parametrize("args", [[], ["apagar"]])
def test_sem_comando_mostra_o_uso(deploy, args):
    resultado, chamadas = deploy(*args)
    assert resultado.returncode == 2 and "Uso:" in resultado.stdout and chamadas == []


def test_script_nao_cria_recursos_nem_mexe_em_permissoes():
    codigo = "\n".join(linha for linha in SCRIPT.read_text().splitlines() if not linha.lstrip().startswith("#"))
    assert not re.search(r"\b(create|delete|add-iam-policy-binding|builds submit|--source|--service-account)\b", codigo)


# ---------------------------------------------------------------- ambientes

OUTRO = """GCP_PROJECT_ID=meu-projeto
GCP_REGION=southamerica-east1
GCS_BUCKET=meu-bucket
BQ_LOCATION=southamerica-east1
BQ_DATASET_BRONZE=b
BQ_DATASET_SILVER=s
BQ_DATASET_GOLD=g
AR_REPOSITORIO=repo
CLOUD_RUN_JOB=job
"""


def test_ambiente_le_outro_arquivo(deploy):
    (deploy.config / "pessoal.env").write_text(OUTRO)
    resultado, [update] = deploy("update", SIM="1", AMBIENTE="pessoal", PROJETO_ATIVO="meu-projeto")
    assert resultado.returncode == 0, resultado.stderr
    imagem = "southamerica-east1-docker.pkg.dev/meu-projeto/repo/pipeline:abc123def456"
    assert update.startswith(f"gcloud run jobs update job --project=meu-projeto --region=southamerica-east1 --image={imagem} ")
    pares = dict(par.split("=") for par in re.search(r"--update-env-vars=(\S+)", update).group(1).split(","))
    assert pares == {
        "GCP_PROJECT_ID": "meu-projeto", "GCS_BUCKET": "meu-bucket", "BQ_DATASET_BRONZE": "b",
        "BQ_DATASET_SILVER": "s", "BQ_DATASET_GOLD": "g", "BQ_LOCATION": "southamerica-east1",
    }


def test_ambiente_ignora_variaveis_ja_exportadas(deploy):
    _, [update] = deploy("update", SIM="1", GCP_PROJECT_ID="outro", GCS_BUCKET="outro", CLOUD_RUN_JOB="outro")
    assert update.startswith(f"gcloud run jobs update {JOB} --project=lab-da-academy ")
    assert "GCS_BUCKET=diego-nyc-taxi" in update


def test_ambiente_recusa_arquivo_incompleto(deploy):
    (deploy.config / "pessoal.env").write_text(OUTRO.replace("CLOUD_RUN_JOB=job\n", ""))
    resultado, chamadas = deploy("update", SIM="1", AMBIENTE="pessoal", PROJETO_ATIVO="meu-projeto")
    assert resultado.returncode == 1 and chamadas == [] and "CLOUD_RUN_JOB" in resultado.stderr


@pytest.mark.parametrize("ambiente", ["nao-existe", "../lab", "Lab", "lab.env"])
def test_ambiente_recusa_nome_invalido_ou_inexistente(deploy, ambiente):
    resultado, chamadas = deploy("update", SIM="1", AMBIENTE=ambiente)
    assert resultado.returncode == 1 and chamadas == []


def test_modelo_de_ambiente_tem_as_mesmas_variaveis_do_lab():
    def nomes(arquivo):
        return [x.split("=")[0] for x in (RAIZ / "config" / arquivo).read_text().splitlines() if x and not x.startswith("#")]

    assert nomes("pessoal.env.exemplo") == nomes("lab.env")


# ---------------------------------------------------------------- imagem


def test_dockerignore_e_lista_de_permissao_e_cobre_os_copy():
    linhas = [x for x in (RAIZ / ".dockerignore").read_text().splitlines() if x and not x.startswith("#")]
    assert linhas[0] == "*"
    permitidos = [x[1:] for x in linhas if x.startswith("!")]
    assert permitidos == ["requirements.txt", "ingestion/", "transformations/", "transformations/gold/"]
    assert "transformations/*" in linhas
    copiados = re.findall(r"^COPY (\S+) ", (RAIZ / "ingestion/Dockerfile").read_text(), re.M)
    assert copiados == ["requirements.txt", "ingestion/", "transformations/gold/"]


def test_dockerfile_python_fixado_sem_root_e_sem_credenciais():
    texto = (RAIZ / "ingestion/Dockerfile").read_text()
    assert texto.count("\nFROM ") + texto.startswith("FROM ") == 1 and "FROM python:3.12-slim\n" in texto
    assert 'ENTRYPOINT ["python", "-m", "ingestion.main"]' in texto
    assert "\nUSER pipeline\n" in texto
    assert not re.search(r"GOOGLE_APPLICATION_CREDENTIALS|\.json|\.env", texto)
