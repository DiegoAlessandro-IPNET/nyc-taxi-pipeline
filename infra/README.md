# Infraestrutura com Terraform

Cria num projeto do GCP tudo o que o pipeline precisa para rodar: APIs, bucket, datasets bronze/silver/gold sem expiração, repositório no Artifact Registry, conta de serviço com papéis mínimos, Cloud Run Job, Cloud Scheduler mensal, um alerta por e-mail quando uma execução falha e o Dataform (repositório ligado ao GitHub, conta de serviço que executa, dataset das conferências e papéis do modo strict act-as, em `dataform.tf`).

O lab-da-academy **não** é gerenciado por aqui: lá os recursos são do owner. Este código é para um projeto em que você é owner.

## O que fica fora

| Item | Como fazer |
|---|---|
| Criar o projeto e vincular o faturamento | `gcloud projects create` e `gcloud billing projects link` |
| Orçamento com alerta | `gcloud billing budgets create` (ou console) |
| DDLs do bronze e da silver, catálogo | `python -m ingestion.sql ... \| bq query`, `python -m ingestion.bigquery_load --semear-catalogo` |
| Build e push da imagem, troca de imagem do job | `AMBIENTE=<nome> scripts/deploy.sh` |
| Cargas | `gcloud run jobs execute` |
| Looker Studio | manual |
| Token do GitHub do Dataform | `gcloud secrets versions add` ([docs/dataform.md](../docs/dataform.md)): fica fora do `terraform.tfstate` |

## Duas aplicações

O job precisa de uma imagem que já exista no Artifact Registry, e o repositório é criado pelo próprio Terraform. Por isso:

1. **Base** (`imagem_tag` vazia): APIs, bucket, datasets, repositório e conta de serviço.
2. Build e push da imagem com `scripts/deploy.sh`.
3. **Job** (`imagem_tag` preenchida, e `email_alerta` para o alerta): Cloud Run Job, permissão de execução, Scheduler e alerta.

Depois disso, novas imagens vão pelo `scripts/deploy.sh deploy`. O Terraform ignora a imagem do job, então não volta para a tag antiga.

## Comandos

```bash
cd infra
cp terraform.tfvars.exemplo terraform.tfvars    # edite projeto e bucket
terraform init
terraform plan                                   # confira o que vai criar
terraform apply

terraform output -raw config_env > ../config/pessoal.env
cd .. && AMBIENTE=pessoal scripts/deploy.sh login && AMBIENTE=pessoal scripts/deploy.sh build && AMBIENTE=pessoal scripts/deploy.sh push
git rev-parse --short=12 HEAD                    # vai em imagem_tag

cd infra   # preencha imagem_tag e email_alerta no terraform.tfvars
terraform apply
```

Canais de e-mail do Monitoring não pedem confirmação. No teste do alerta, confira também a caixa de spam.

## Estado

O estado fica em `infra/terraform.tfstate`, na sua máquina e fora do Git. Ele é o que liga o código aos recursos criados: sem ele, o Terraform tentaria criar tudo de novo. Para guardar no Cloud Storage (recomendado se mais de uma máquina for usar), crie um bucket só para isso e acrescente em `versions.tf`:

```hcl
backend "gcs" {
  bucket = "<bucket-do-estado>"
  prefix = "nyc-taxi"
}
```

e rode `terraform init -migrate-state`.

## Desfazer

`terraform destroy` apaga o job, o Scheduler, o alerta, a conta de serviço e o repositório. Bucket e datasets com dados **não** são apagados (`force_destroy` e `delete_contents_on_destroy` desligados): o destroy falha neles de propósito. Para apagar tudo de uma vez, `gcloud projects delete <projeto>`.
