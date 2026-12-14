# Infraestrutura do pipeline NYC Taxi num projeto do GCP.
# Fica fora do Terraform: criar o projeto e vincular o faturamento, o orçamento, os DDLs,
# o catálogo, o build da imagem e as cargas (passo a passo em infra/README.md).

locals {
  apis = [
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "cloudscheduler.googleapis.com",
    "dataform.googleapis.com",
    "iam.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "run.googleapis.com",
    "secretmanager.googleapis.com",
    "storage.googleapis.com",
  ]
  datasets = {
    bronze = var.dataset_bronze
    silver = var.dataset_silver
    gold   = var.dataset_gold
  }
  imagem    = "${var.regiao}-docker.pkg.dev/${var.projeto}/${var.repositorio_imagens}/pipeline"
  criar_job = var.imagem_tag != ""
}

resource "google_project_service" "apis" {
  for_each           = toset(local.apis)
  service            = each.value
  disable_on_destroy = false
}

# ---------------------------------------------------------------- armazenamento

resource "google_storage_bucket" "dados" {
  name                        = var.bucket
  location                    = upper(var.regiao) # mesma região dos datasets, senão o load job falha
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  depends_on = [google_project_service.apis]
}

# Sem expiração padrão: as tabelas não somem (o lab começou com 60 dias e precisou corrigir).
resource "google_bigquery_dataset" "camadas" {
  for_each                   = local.datasets
  dataset_id                 = each.value
  location                   = var.regiao
  description                = "NYC Taxi: camada ${each.key}."
  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

resource "google_artifact_registry_repository" "imagens" {
  repository_id = var.repositorio_imagens
  location      = var.regiao
  format        = "DOCKER"
  description   = "Imagens do pipeline NYC Taxi."

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------- conta de serviço (papéis mínimos)

resource "google_service_account" "pipeline" {
  account_id   = var.job
  display_name = "NYC Taxi pipeline (Cloud Run Job)"

  depends_on = [google_project_service.apis]
}

locals {
  membro_sa = "serviceAccount:${google_service_account.pipeline.email}"
}

# bigquery.jobs.create só existe no nível do projeto.
resource "google_project_iam_member" "sa_bigquery_job_user" {
  project = var.projeto
  role    = "roles/bigquery.jobUser"
  member  = local.membro_sa

  depends_on = [google_project_service.apis]
}

resource "google_storage_bucket_iam_member" "sa_bucket" {
  bucket = google_storage_bucket.dados.name
  role   = "roles/storage.objectAdmin"
  member = local.membro_sa
}

resource "google_bigquery_dataset_iam_member" "sa_datasets" {
  for_each   = google_bigquery_dataset.camadas
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = local.membro_sa
}
