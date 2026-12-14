output "conta_de_servico" {
  value = google_service_account.pipeline.email
}

output "imagem" {
  description = "Imagem sem tag: o scripts/deploy.sh envia para cá."
  value       = local.imagem
}

output "job" {
  value = local.criar_job ? google_cloud_run_v2_job.pipeline[0].name : "(ainda não criado: preencha imagem_tag)"
}

output "dataform_repositorio" {
  description = "DATAFORM_REPOSITORIO, para rodar python -m ingestion.dataform local."
  value       = google_dataform_repository.transformacoes.id
}

output "dataform_sa" {
  value = google_service_account.dataform.email
}

output "dataform_secret_token" {
  description = "Secret do token do GitHub: o valor entra com gcloud secrets versions add."
  value       = google_secret_manager_secret.github_token.secret_id
}

output "config_env" {
  description = "Conteúdo de config/<ambiente>.env para o scripts/deploy.sh e para rodar local."
  value       = <<-EOT
    GCP_PROJECT_ID=${var.projeto}
    GCP_REGION=${var.regiao}
    GCS_BUCKET=${google_storage_bucket.dados.name}
    BQ_LOCATION=${var.regiao}
    BQ_DATASET_BRONZE=${google_bigquery_dataset.camadas["bronze"].dataset_id}
    BQ_DATASET_SILVER=${google_bigquery_dataset.camadas["silver"].dataset_id}
    BQ_DATASET_GOLD=${google_bigquery_dataset.camadas["gold"].dataset_id}
    AR_REPOSITORIO=${google_artifact_registry_repository.imagens.repository_id}
    CLOUD_RUN_JOB=${var.job}
  EOT
}
