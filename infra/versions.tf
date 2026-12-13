terraform {
  required_version = ">= 1.9"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }

  # Estado local (terraform.tfstate, fora do Git). Para guardar no Cloud Storage, veja infra/README.md.
}

provider "google" {
  project = var.projeto
  region  = var.regiao
}
