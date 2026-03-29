# DynamoDB de Override de Predicates

Esta pasta cria a tabela DynamoDB usada para overrides extraordinarios de
`push_down_predicate` dos Glue Jobs.

## Estrutura da chave

- `pk`: contexto da execucao, por exemplo `DATA_REF`
- `sk`: combinacao `JOB_NAME#table_name`

## Campos esperados nos itens

- `predicate`
- `enabled`
- `job_name`
- `table_name`
- `data_ref`
- `expires_at`

## Uso

```bash
terraform init
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars
```

## Exemplo de item

```json
{
  "pk": "202501",
  "sk": "job-import-credito#tbki8005_ctrt_cred_mensal",
  "predicate": "data_referencia_posicao = '20250131'",
  "enabled": true,
  "job_name": "job-import-credito",
  "table_name": "tbki8005_ctrt_cred_mensal",
  "data_ref": "202501",
  "expires_at": 1767225600
}
```
