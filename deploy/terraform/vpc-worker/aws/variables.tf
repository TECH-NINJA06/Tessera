variable "name" {
  description = "Prefix for every resource."
  type        = string
  default     = "tessera-vpc-worker"
}

variable "region" {
  description = "AWS region of the bucket and the workers."
  type        = string
}

variable "bucket" {
  description = "The bucket Tessera's connection names (sources and outputs)."
  type        = string
}

variable "tessera_root" {
  description = "The connection's root prefix: the only place the workers write."
  type        = string
  default     = "tessera"
}

variable "source_prefixes" {
  description = "Prefixes the workers may read sources from (empty string: the whole bucket)."
  type        = list(string)
  default     = [""]
}

variable "connection_ids" {
  description = "Tessera connection ids these workers hold credentials for (the task role, via the account's identity)."
  type        = list(string)
}

variable "vpc_id" {
  type = string
}

variable "subnet_ids" {
  description = "Private subnets with a route out (NAT) to the Tessera gateway."
  type        = list(string)
}

variable "route_table_ids" {
  description = "Route tables of those subnets, for the S3 gateway endpoint (media stays on the AWS network)."
  type        = list(string)
  default     = []
}

variable "gateway" {
  description = "host:port of the Tessera VPC gateway."
  type        = string
}

variable "gateway_cidrs" {
  description = "Addresses of the Tessera gateway: the only destination outside AWS the workers may reach."
  type        = list(string)
}

variable "gateway_port" {
  type    = number
  default = 7443
}

variable "image" {
  description = "The tessera-worker image (the same image Tessera runs)."
  type        = string
}

variable "worker_count" {
  type    = number
  default = 2
}

variable "cpu" {
  type    = number
  default = 4096
}

variable "memory" {
  type    = number
  default = 8192
}

variable "slots" {
  description = "Jobs per worker at once."
  type        = number
  default     = 1
}

variable "pool_ca_pem" {
  description = "ca.pem from `tessera-api admin vpc create-pool`."
  type        = string
}

variable "pool_cert_pem" {
  description = "worker.pem from `tessera-api admin vpc create-pool`."
  type        = string
}

variable "pool_key_pem" {
  description = "worker.key from `tessera-api admin vpc create-pool`; stored in Secrets Manager only."
  type        = string
  sensitive   = true
}

variable "log_retention_days" {
  type    = number
  default = 30
}
