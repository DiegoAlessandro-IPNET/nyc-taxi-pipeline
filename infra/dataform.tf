# Dataform: silver, gold e consumo (definitions/ e includes/ na raiz do repositório do GitHub).
# O Cloud Run Job compila a branch main e roda a invocação pela API (ingestion/dataform.py).
#
# Fica fora do Terraform o token do GitHub: o secret é criado vazio e o valor entra à mão
# (gcloud secrets versions add), para o token não ficar no terraform.tfstate. Passo a passo
# em docs/dataform.md.

data "google_project" "atual" {}

locals {
  # Agente de serviço do Dataform: criado pelo Google junto com o primeiro repositório.
  agente_dataform = "serviceAccount:service-${data.google_project.atual.number}@gcp-sa-dataform.iam.gserviceaccount.com"
  membro_dataform = "serviceAccount:${google_service_account.dataform.email}"
}

# ---------------------------------------------------------------- token do GitHub

resource "google_secret_manager_secret" "github_token" {
  secret_id = "${var.dataform_repositorio}-github-token"

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

# O agente do Dataform lê o token para buscar o código no GitHub.
resource "google_secret_manager_secret_iam_member" "agente_le_token" {
  secret_id = google_secret_manager_secret.github_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = local.agente_dataform

  depends_on = [google_dataform_repository.transformacoes]
}

# ---------------------------------------------------------------- conta de serviço que executa

resource "google_service_account" "dataform" {
  account_id   = var.dataform_sa
  display_name = "NYC Taxi: execução do Dataform (silver, gold e consumo)"

  depends_on = [google_project_service.apis]
}

resource "google_project_iam_member" "dataform_bigquery_job_user" {
  project = var.projeto
  role    = "roles/bigquery.jobUser"
  member  = local.membro_dataform
}

# Lê o bronze (o job carrega); escreve na silver, no gold e nas conferências.
resource "google_bigquery_dataset_iam_member" "dataform_le_bronze" {
  dataset_id = google_bigquery_dataset.camadas["bronze"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = local.membro_dataform
}

resource "google_bigquery_dataset_iam_member" "dataform_escreve" {
  for_each = {
    silver       = google_bigquery_dataset.camadas["silver"].dataset_id
    gold         = google_bigquery_dataset.camadas["gold"].dataset_id
    conferencias = google_bigquery_dataset.conferencias.dataset_id
  }
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = local.membro_dataform
}

# Views das assertions do Dataform (as conferências): uma por conferência, sem dados.
resource "google_bigquery_dataset" "conferencias" {
  dataset_id                 = var.dataset_conferencias
  location                   = var.regiao
  description                = "NYC Taxi: conferências (assertions) do Dataform."
  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

# Modo strict act-as (obrigatório no Dataform): o agente gera o token da conta que executa...
resource "google_service_account_iam_member" "agente_usa_sa_dataform" {
  for_each           = toset(["roles/iam.serviceAccountTokenCreator", "roles/iam.serviceAccountUser"])
  service_account_id = google_service_account.dataform.name
  role               = each.value
  member             = local.agente_dataform

  depends_on = [google_dataform_repository.transformacoes]
}

# ... e quem dispara a invocação (a conta do job) precisa poder agir como ela.
resource "google_service_account_iam_member" "pipeline_usa_sa_dataform" {
  service_account_id = google_service_account.dataform.name
  role               = "roles/iam.serviceAccountUser"
  member             = local.membro_sa
}

# ---------------------------------------------------------------- repositório

resource "google_dataform_repository" "transformacoes" {
  name            = var.dataform_repositorio
  region          = var.regiao
  display_name    = "NYC Taxi: silver, gold e consumo"
  service_account = google_service_account.dataform.email

  git_remote_settings {
    url            = var.dataform_git_url
    default_branch = "main"
    # versão explícita: a documentação do Dataform mostra só projects/*/secrets/*/versions/<número>
    authentication_token_secret_version = "${google_secret_manager_secret.github_token.id}/versions/${var.dataform_token_versao}"
  }

  depends_on = [google_project_service.apis]
}

# A conta do job cria compilações e invocações só neste repositório.
resource "google_dataform_repository_iam_member" "pipeline_editor" {
  repository = google_dataform_repository.transformacoes.name
  region     = var.regiao
  role       = "roles/dataform.editor"
  member     = local.membro_sa
}
