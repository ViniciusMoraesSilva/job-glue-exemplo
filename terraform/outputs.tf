output "dynamodb_table_name" {
  description = "Nome da tabela DynamoDB criada para override de predicates."
  value       = aws_dynamodb_table.glue_predicate_overrides.name
}

output "dynamodb_table_arn" {
  description = "ARN da tabela DynamoDB criada para override de predicates."
  value       = aws_dynamodb_table.glue_predicate_overrides.arn
}
