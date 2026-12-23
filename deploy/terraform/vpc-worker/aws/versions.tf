# Tessera customer-VPC worker on AWS (Phase 4): ECS Fargate in the customer's own account, outbound only.
terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.40"
    }
  }
}
