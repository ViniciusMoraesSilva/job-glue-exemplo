provider "aws" {
  region = var.aws_region
}

resource "aws_dynamodb_table" "glue_predicate_overrides" {
  name         = var.table_name
  billing_mode = var.billing_mode
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = var.enable_ttl
  }

  point_in_time_recovery {
    enabled = true
  }

  tags = var.tags
}
