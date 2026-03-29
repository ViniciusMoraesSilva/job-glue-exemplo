"""Utilitário para leitura de predicate override no DynamoDB."""


def obter_predicate_override_ddb(
    dynamodb_resource, job_name: str, table_name: str, data_ref: str
) -> str | None:
    """
    Busca o predicate override de uma combinação de job, tabela e data_ref.

    Args:
        dynamodb_resource: Recurso boto3 do DynamoDB.
        job_name: Nome do job em execução.
        table_name: Nome lógico da tabela.
        data_ref: Data de referência da execução.

    Returns:
        Predicate configurado no DynamoDB ou ``None`` quando não existir ou
        estiver desabilitado.
    """
    tabela = dynamodb_resource.Table("glue_predicate_overrides")
    resposta = tabela.get_item(
        Key={
            "pk": data_ref,
            "sk": f"{job_name}#{table_name}",
        }
    )
    item = resposta.get("Item")

    if not item or not item.get("enabled", False):
        return None

    return item.get("predicate")
