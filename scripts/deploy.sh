#!/usr/bin/env bash
# Build local, push da imagem e atualização/execução do Cloud Run Job.
#
# Uso:
#   scripts/deploy.sh build                       imagem local com Docker (não acessa o GCP)
#   scripts/deploy.sh login                       uma vez: Docker autentica no Artifact Registry
#   scripts/deploy.sh push                        envia a imagem
#   scripts/deploy.sh update                      o job passa a usar a imagem (não executa)
#   scripts/deploy.sh execute [AAAA-MM AAAA-MM]   roda o job (sem meses: M-2) e espera terminar
#   scripts/deploy.sh deploy                      build + push + update
#
# AMBIENTE=nome  lê projeto, região, bucket, datasets, repositório e job de config/<nome>.env
#                (padrão: lab, o lab-da-academy). Modelo em config/pessoal.env.exemplo.
# DRY_RUN=1      só mostra os comandos.
# SIM=1          não pede confirmação (para uso sem terminal).
#
# A tag é o commit atual, então build, push e update têm de rodar no mesmo commit.
# O job, o repositório de imagens e a conta de serviço já têm de existir: este script não
# cria recursos nem altera permissões.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

erro() { echo "erro: $*" >&2; exit 1; }

readonly AMBIENTE="${AMBIENTE:-lab}"
[[ "$AMBIENTE" =~ ^[a-z0-9_-]+$ ]] || erro "AMBIENTE inválido: '${AMBIENTE}' (use letras minúsculas, números, - ou _)"
readonly ARQUIVO_AMBIENTE="config/${AMBIENTE}.env"
[[ -f "$ARQUIVO_AMBIENTE" ]] || erro "não existe ${ARQUIVO_AMBIENTE} (modelo em config/pessoal.env.exemplo)"

# Só as variáveis do arquivo de ambiente valem: as já exportadas no terminal são ignoradas.
readonly VARIAVEIS_AMBIENTE=(GCP_PROJECT_ID GCP_REGION GCS_BUCKET BQ_LOCATION BQ_DATASET_BRONZE
  BQ_DATASET_SILVER BQ_DATASET_GOLD AR_REPOSITORIO CLOUD_RUN_JOB)
unset "${VARIAVEIS_AMBIENTE[@]}"
# shellcheck source=/dev/null
source "$ARQUIVO_AMBIENTE"
for variavel in "${VARIAVEIS_AMBIENTE[@]}"; do
  [[ -n "${!variavel:-}" ]] || erro "${ARQUIVO_AMBIENTE} não define ${variavel}"
done

readonly PROJETO="$GCP_PROJECT_ID"
readonly REGIAO="$GCP_REGION"
readonly REGISTRO="${REGIAO}-docker.pkg.dev"
readonly IMAGEM="${REGISTRO}/${PROJETO}/${AR_REPOSITORIO}/pipeline"
readonly JOB="$CLOUD_RUN_JOB"
readonly ENV_VARS="GCP_PROJECT_ID=${PROJETO},GCS_BUCKET=${GCS_BUCKET},BQ_DATASET_BRONZE=${BQ_DATASET_BRONZE},BQ_DATASET_SILVER=${BQ_DATASET_SILVER},BQ_DATASET_GOLD=${BQ_DATASET_GOLD},BQ_LOCATION=${BQ_LOCATION}"
readonly NA_IMAGEM=(ingestion transformations/gold requirements.txt .dockerignore)

uso() { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; }

rodar() {
  printf '+'; printf ' %q' "$@"; echo
  [[ "${DRY_RUN:-}" == 1 ]] || "$@"
}

confirmar() {
  [[ "${DRY_RUN:-}" == 1 || "${SIM:-}" == 1 ]] && return
  local resposta
  read -r -p "$1 Digite sim para continuar: " resposta
  [[ "$resposta" == sim ]] || erro "cancelado"
}

conferir_projeto() {
  local ativo
  ativo="$(gcloud config get-value project 2>/dev/null)"
  [[ "$ativo" == "$PROJETO" ]] || erro "projeto ativo do gcloud é '${ativo}', esperado '${PROJETO}'"
}

conferir_commit() {
  [[ -z "$(git status --porcelain -- "${NA_IMAGEM[@]}")" ]] \
    || erro "há mudanças sem commit no que vai para a imagem: a tag (commit) não diria o que ela contém"
}

imagem_com_tag() { echo "${IMAGEM}:$(git rev-parse --short=12 HEAD)"; }

cmd_build() {
  conferir_commit
  rodar docker build --platform linux/amd64 -f ingestion/Dockerfile -t "$(imagem_com_tag)" .
}

cmd_login() {
  conferir_projeto
  rodar gcloud auth configure-docker "$REGISTRO" --quiet
}

cmd_push() {
  conferir_projeto
  conferir_commit
  confirmar "Vai enviar $(imagem_com_tag)."
  rodar docker push "$(imagem_com_tag)"
}

# --max-retries=0: a ingestão já tenta de novo por etapa; repetir o job inteiro gastaria cota.
# --memory=1Gi: no Cloud Run, o arquivo baixado em /tmp ocupa memória.
cmd_update() {
  conferir_projeto
  conferir_commit
  confirmar "Vai atualizar o job ${JOB} para $(imagem_com_tag)."
  rodar gcloud run jobs update "$JOB" --project="$PROJETO" --region="$REGIAO" \
    --image="$(imagem_com_tag)" --update-env-vars="$ENV_VARS" \
    --memory=1Gi --task-timeout=3600s --max-retries=0
}

cmd_execute() {
  local mes extra=()
  if (( $# == 2 )); then
    for mes in "$@"; do
      [[ "$mes" =~ ^20[0-9]{2}-(0[1-9]|1[0-2])$ ]] || erro "mês inválido: '${mes}' (use AAAA-MM)"
    done
    extra=(--args="--start=$1,--end=$2")
  elif (( $# != 0 )); then
    erro "execute aceita nenhum mês (M-2) ou dois: início e fim"
  fi
  conferir_projeto
  confirmar "Vai executar o job ${JOB} (${*:-mês M-2}) e gastar cota do BigQuery da conta de serviço."
  rodar gcloud run jobs execute "$JOB" --project="$PROJETO" --region="$REGIAO" --wait ${extra[@]+"${extra[@]}"}
}

comando="${1:-}"
(( $# > 0 )) && shift
case "$comando" in
  build) cmd_build ;;
  login) cmd_login ;;
  push) cmd_push ;;
  update) cmd_update ;;
  execute) cmd_execute "$@" ;;
  deploy) cmd_build; cmd_push; cmd_update ;;
  *) uso; exit 2 ;;
esac
