variable "project" {
  type = string
}

variable "name" {
  type    = string
  default = "tessera-vpc-worker"
}

variable "bucket" {
  description = "The GCS bucket Tessera's connection names."
  type        = string
}

variable "tessera_root" {
  description = "The connection's root prefix: the only place the workers write."
  type        = string
  default     = "tessera"
}

variable "connection_ids" {
  description = "Tessera connection ids these workers hold credentials for."
  type        = list(string)
}

variable "namespace" {
  description = "Kubernetes namespace of the Helm release."
  type        = string
  default     = "tessera"
}

variable "kubernetes_service_account" {
  description = "serviceAccount.name of the Helm release."
  type        = string
  default     = "tessera-vpc-worker"
}

variable "pool_key_pem" {
  description = "worker.key from `tessera-api admin vpc create-pool`."
  type        = string
  sensitive   = true
}
