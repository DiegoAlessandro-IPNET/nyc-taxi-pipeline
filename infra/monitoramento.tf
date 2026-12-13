# Alerta por e-mail quando uma execução do job termina com falha.

resource "google_monitoring_notification_channel" "email" {
  count        = local.criar_job && var.email_alerta != "" ? 1 : 0
  display_name = "NYC Taxi: e-mail"
  type         = "email"
  labels = {
    email_address = var.email_alerta
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "execucao_falhou" {
  count        = local.criar_job && var.email_alerta != "" ? 1 : 0
  display_name = "NYC Taxi: execução do job com falha"
  combiner     = "OR"

  conditions {
    display_name = "Execução com resultado failed"

    condition_threshold {
      filter          = "resource.type = \"cloud_run_job\" AND resource.labels.job_name = \"${google_cloud_run_v2_job.pipeline[0].name}\" AND metric.type = \"run.googleapis.com/job/completed_execution_count\" AND metric.labels.result = \"failed\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  documentation {
    content   = "Uma execução do job ${var.job} falhou. Veja os logs: gcloud logging read 'resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"${var.job}\"' --limit=50 --project=${var.projeto}"
    mime_type = "text/markdown"
  }

  alert_strategy {
    auto_close = "86400s"
  }

  notification_channels = [google_monitoring_notification_channel.email[0].id]
}
