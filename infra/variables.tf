variable "projeto" {
  description = "ID do projeto do GCP (já criado e com faturamento vinculado)."
  type        = string
}

variable "regiao" {
  description = "Região do bucket, dos datasets, do Artifact Registry, do job e do Scheduler."
  type        = string
  default     = "us-central1"
}

variable "bucket" {
  description = "Nome do bucket dos arquivos da TLC (único no mundo)."
  type        = string
}

variable "dataset_bronze" {
  type    = string
  default = "nyc_bronze"
}

variable "dataset_silver" {
  type    = string
  default = "nyc_silver"
}

variable "dataset_gold" {
  type    = string
  default = "nyc_gold"
}

variable "repositorio_imagens" {
  description = "Repositório Docker no Artifact Registry."
  type        = string
  default     = "nyc-taxi"
}

variable "job" {
  description = "Nome do Cloud Run Job e da conta de serviço."
  type        = string
  default     = "nyc-taxi-pipeline"
}

variable "imagem_tag" {
  description = <<-EOT
    Tag da imagem no Artifact Registry (o commit, 12 caracteres). Vazia: cria só a base
    (APIs, bucket, datasets, repositório, conta de serviço), sem job, Scheduler nem alerta,
    porque o job precisa de uma imagem que já exista. Depois do primeiro push, preencha e
    aplique de novo. Trocas de imagem seguintes são do scripts/deploy.sh, não do Terraform.
  EOT
  type        = string
  default     = ""
}

variable "agendamento" {
  description = "Cron do Scheduler (padrão: dia 5, 06:00)."
  type        = string
  default     = "0 6 5 * *"
}

variable "fuso_horario" {
  type    = string
  default = "America/Sao_Paulo"
}

variable "email_alerta" {
  description = "E-mail que recebe o alerta de execução com falha. Vazio: sem alerta."
  type        = string
  default     = ""
}
