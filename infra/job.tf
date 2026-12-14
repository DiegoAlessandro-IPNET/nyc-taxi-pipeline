# Cloud Run Job e Cloud Scheduler: só com var.imagem_tag preenchida (o job precisa da imagem).

resource "google_cloud_run_v2_job" "pipeline" {
  count               = local.criar_job ? 1 : 0
  name                = var.job
  location            = var.regiao
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.pipeline.email
      timeout         = "3600s"
      max_retries     = 0 # a ingestão já tenta de novo por etapa; repetir o job gastaria cota

      containers {
        image = "${local.imagem}:${var.imagem_tag}"

        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi" # o arquivo baixado em /tmp ocupa memória
          }
        }

        env {
          name  = "GCP_PROJECT_ID"
          value = var.projeto
        }
        env {
          name  = "GCS_BUCKET"
          value = google_storage_bucket.dados.name
        }
        env {
          name  = "BQ_LOCATION"
          value = var.regiao
        }
        env {
          name  = "BQ_DATASET_BRONZE"
          value = google_bigquery_dataset.camadas["bronze"].dataset_id
        }
        env {
          name  = "BQ_DATASET_SILVER"
          value = google_bigquery_dataset.camadas["silver"].dataset_id
        }
        env {
          name  = "BQ_DATASET_GOLD"
          value = google_bigquery_dataset.camadas["gold"].dataset_id
        }
        env {
          name  = "MOTOR_TRANSFORMACAO"
          value = var.motor_transformacao
        }
        env {
          name  = "DATAFORM_REPOSITORIO"
          value = google_dataform_repository.transformacoes.id
        }
        env {
          name  = "DATAFORM_SA"
          value = google_service_account.dataform.email
        }
        # trava de bytes do Dataform (ingestion/dataform.py): teto do dry run por tag, em GiB
        dynamic "env" {
          for_each = var.dataform_teto_gib
          content {
            name  = "DATAFORM_TETO_GIB_${upper(env.key)}"
            value = tostring(env.value)
          }
        }
      }
    }
  }

  lifecycle {
    # Novas imagens vão pelo scripts/deploy.sh: o Terraform não volta para a tag antiga.
    ignore_changes = [
      template[0].template[0].containers[0].image,
      client,
      client_version,
    ]
  }

  depends_on = [
    google_project_iam_member.sa_bigquery_job_user,
    google_storage_bucket_iam_member.sa_bucket,
    google_bigquery_dataset_iam_member.sa_datasets,
    google_dataform_repository_iam_member.pipeline_editor,
    google_service_account_iam_member.pipeline_usa_sa_dataform,
  ]
}

# A conta de serviço dispara o job pelo Scheduler (run.jobs.run).
resource "google_cloud_run_v2_job_iam_member" "sa_invoker" {
  count    = local.criar_job ? 1 : 0
  name     = google_cloud_run_v2_job.pipeline[0].name
  location = var.regiao
  role     = "roles/run.invoker"
  member   = local.membro_sa
}

# Sem argumentos o job processa o mês M-2 (a TLC publica com ~2 meses de atraso).
resource "google_cloud_scheduler_job" "mensal" {
  count       = local.criar_job ? 1 : 0
  name        = "${var.job}-mensal"
  region      = var.regiao
  description = "Yellow Taxi: carga mensal do mes M-2"
  schedule    = var.agendamento
  time_zone   = var.fuso_horario

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.projeto}/locations/${var.regiao}/jobs/${google_cloud_run_v2_job.pipeline[0].name}:run"

    oauth_token {
      service_account_email = google_service_account.pipeline.email
      scope                 = "https://www.googleapis.com/auth/cloud-platform"
    }
  }

  depends_on = [google_cloud_run_v2_job_iam_member.sa_invoker]
}
