# Agendamento

O Cloud Scheduler dispara o Cloud Run Job `diego-nyc-taxi-pipeline` uma vez por mês. Sem argumentos, o job processa o mês M-2, porque a TLC publica com cerca de 2 meses de atraso. Mês ainda não publicado termina como `INDISPONIVEL`, sem falha.

O mês M-2 entra no bronze, na silver, no gold e nas tabelas de consumo. O dashboard abre em 2022, então o mês novo só aparece quando alguém escolhe o período dele.

## Imagem e job

O job, o repositório de imagens e a conta de serviço foram criados pelo owner do projeto. A imagem é construída na máquina local e enviada ao Artifact Registry:

```bash
DRY_RUN=1 scripts/deploy.sh deploy     # só mostra os comandos
scripts/deploy.sh login                # uma vez
scripts/deploy.sh deploy               # build + push + update
scripts/deploy.sh execute 2022-01 2022-01
AMBIENTE=pessoal scripts/deploy.sh deploy   # outro projeto, com config/pessoal.env
gcloud logging read 'resource.type="cloud_run_job" AND resource.labels.job_name="diego-nyc-taxi-pipeline"' \
  --project=lab-da-academy --limit=50 --format='value(textPayload)'
```

| Item | Valor |
|---|---|
| Imagem | `us-central1-docker.pkg.dev/lab-da-academy/diego-nyc-taxi/pipeline:<commit>` |
| Job | `diego-nyc-taxi-pipeline` (us-central1) |
| Conta de serviço | `diego-nyc-taxi-pipeline@lab-da-academy.iam.gserviceaccount.com` |
| Memória, tempo, novas tentativas | 1 GiB, 1 h, 0 |

**Novas tentativas = 0:** cada etapa da ingestão já tenta de novo. Repetir o job inteiro não duplica dados, mas gasta cota de consulta e grava mais linhas no log.

**Primeira execução (02/12/2026):** `execute 2022-01 2022-01` terminou com sucesso em 1 min 38 s, com a imagem do commit `0bd855d`, e gravou 1 linha `SUCESSO` em `log_execucoes`.

**Para ler os logs**, o usuário precisa de `roles/logging.viewer` no projeto.

**Pré-requisito local:** o usuário precisa de acesso ao Docker (`docker version` tem de mostrar o servidor).

## Comando para o owner

Pedido: criar o agendamento. Quem executa precisa de `roles/cloudscheduler.admin` no projeto e de `roles/iam.serviceAccountUser` na conta de serviço.

```bash
gcloud scheduler jobs create http diego-nyc-taxi-pipeline-mensal \
  --project=lab-da-academy \
  --location=us-central1 \
  --description="Yellow Taxi: carga mensal do mes M-2" \
  --schedule="0 6 5 * *" \
  --time-zone="America/Sao_Paulo" \
  --uri="https://run.googleapis.com/v2/projects/lab-da-academy/locations/us-central1/jobs/diego-nyc-taxi-pipeline:run" \
  --http-method=POST \
  --oauth-service-account-email=diego-nyc-taxi-pipeline@lab-da-academy.iam.gserviceaccount.com \
  --oauth-token-scope=https://www.googleapis.com/auth/cloud-platform
```

- **O que faz:** todo dia 5, às 06:00 de Brasília, chama a API do Cloud Run para executar o job.
- **Permissão para disparar:** a conta de serviço já tem `roles/run.jobsExecutor` no job (`run.jobs.run`). Esse papel não permite trocar argumentos, e a chamada não troca: o job roda com o padrão (M-2).
- **Custo:** 1 job do Scheduler (os 3 primeiros da conta de faturamento são gratuitos) e alguns minutos de Cloud Run por mês.
- **Testar sem esperar o dia 5:** `gcloud scheduler jobs run diego-nyc-taxi-pipeline-mensal --project=lab-da-academy --location=us-central1`.
- **Desfazer:** `gcloud scheduler jobs delete diego-nyc-taxi-pipeline-mensal --project=lab-da-academy --location=us-central1`.

A conta de serviço também precisa, para o job funcionar:
- `roles/storage.objectAdmin` no bucket `diego-nyc-taxi`;
- `roles/bigquery.jobUser` no projeto;
- escrita nos datasets `diego_bronze`, `diego_silver` e `diego_gold`.
