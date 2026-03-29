variable "aws_region" {
  description = "Regiao AWS onde a tabela DynamoDB sera criada."
  type        = string
  default     = "sa-east-1"
}

variable "table_name" {
  description = "Nome da tabela DynamoDB de override de predicates."
  type        = string
  default     = "glue_predicate_overrides"
}

variable "billing_mode" {
  description = "Modo de cobranca da tabela DynamoDB."
  type        = string
  default     = "PAY_PER_REQUEST"
}

variable "enable_ttl" {
  description = "Habilita TTL usando o atributo expires_at."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Tags aplicadas na tabela DynamoDB."
  type        = map(string)
  default = {
    Project   = "jobglue"
    ManagedBy = "terraform"
    Purpose   = "glue-predicate-overrides"
  }
}
