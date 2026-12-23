# Tessera customer-VPC worker on GCP (Phase 4): the identity and secrets for the Helm chart on the customer's GKE.
terraform {
  required_version = ">= 1.6"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.20"
    }
  }
}
