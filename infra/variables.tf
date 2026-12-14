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

variable "dataset_conferencias" {
  description = "Dataset das conferências (assertions) do Dataform."
  type        = string
  default     = "nyc_conferencias"
}

variable "dataform_repositorio" {
  description = "Nome do repositório do Dataform (e prefixo do secret do token do GitHub)."
  type        = string
  default     = "nyc-taxi"
}

variable "dataform_sa" {
  description = "Conta de serviço que executa o Dataform."
  type        = string
  default     = "nyc-taxi-dataform"
}

variable "dataform_git_url" {
  description = "Repositório do GitHub com definitions/ e includes/ na raiz."
  type        = string
  default     = "https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline.git"
}

variable "motor_transformacao" {
  description = "python: silver e gold pelo SQL gerado em Python; dataform: pelo Dataform."
  type        = string
  default     = "dataform"

  validation {
    condition     = contains(["python", "dataform"], var.motor_transformacao)
    error_message = "Use python ou dataform."
  }
}

variable "dataform_token_versao" {
  description = "Versão do secret do token do GitHub que o Dataform usa. Ao trocar o token (gcloud secrets versions add), aumente e aplique."
  type        = string
  default     = "1"
}

variable "dataform_teto_gib" {
  description = "Trava de bytes do Dataform: teto do dry run de cada ação, em GiB, pela tag (silver, gold, consumo). Passou: a invocação não é criada."
  type        = map(number)
  default = {
    silver  = 5
    gold    = 10
    consumo = 1
  }

  validation {
    condition     = alltrue([for tag, gib in var.dataform_teto_gib : contains(["silver", "gold", "consumo"], tag) && gib > 0])
    error_message = "Use só as tags silver, gold e consumo, com valores maiores que zero."
  }
}
