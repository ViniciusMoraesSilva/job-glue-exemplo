"""Funções auxiliares para gravação de resultados no Glue Catalog."""

import json
import logging
from pathlib import Path
from typing import Any

from awsglue.dynamicframe import DynamicFrame
from pyspark.sql import DataFrame

CONFIG_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "gravar_catalogo_glue.json"
)
GROUP_FILES_MODE = "inPartition"
GROUP_SIZE_BYTES = str(128 * 1024 * 1024)


def _carregar_configuracao_glue() -> dict:
    """
    Carrega o arquivo JSON de configuração da escrita no Glue.

    Returns:
        Dicionário com a configuração de gravação.
    """
    if not CONFIG_PATH.exists():
        raise FileNotFoundError(
            f"Arquivo de configuracao do Glue nao encontrado: {CONFIG_PATH}"
        )

    with CONFIG_PATH.open(encoding="utf-8") as arquivo_config:
        return json.load(arquivo_config)


def _obter_configuracao_catalog_glue(args: dict) -> dict:
    """
    Resolve a configuração final do catálogo Glue a partir dos argumentos do job.

    Args:
        args: Argumentos recebidos pelo job.

    Returns:
        Configuração final do catálogo Glue já mesclada com os defaults.
    """
    ambiente = args.get("AMBIENTE")
    if not ambiente:
        raise ValueError("Argumento AMBIENTE nao encontrado.")

    configuracao = _carregar_configuracao_glue()
    defaults = configuracao.get("defaults")
    if not defaults:
        raise ValueError("Bloco defaults nao encontrado na configuracao do Glue.")

    try:
        configuracao_especifica = configuracao["ambientes"][ambiente]
    except KeyError as exc:
        raise ValueError(
            f"Configuracao de destino Glue nao encontrada para ambiente={ambiente}."
        ) from exc

    return {**defaults, **configuracao_especifica}


def _obter_partition_keys_destino(
    df_entrada: DataFrame, configuracao_catalogo_glue: dict
) -> list[str]:
    """
    Valida e retorna as chaves de partição configuradas para a gravação.

    Args:
        df_entrada: DataFrame final que será gravado.
        configuracao_catalogo_glue: Configuração final do catálogo Glue.

    Returns:
        Lista de colunas de partição válidas no DataFrame.
    """
    partition_keys = [
        coluna.strip()
        for coluna in configuracao_catalogo_glue["partition_keys_destino"]
        if coluna.strip()
    ]

    if not partition_keys:
        raise ValueError(
            "A configuracao partition_keys_destino deve conter ao menos uma coluna."
        )

    colunas_invalidas = [
        coluna for coluna in partition_keys if coluna not in df_entrada.columns
    ]
    if colunas_invalidas:
        raise ValueError(
            "Colunas de particionamento nao encontradas no DataFrame final: "
            + ", ".join(colunas_invalidas)
        )

    return partition_keys


def _montar_caminho_destino_s3(configuracao_catalogo_glue: dict) -> str:
    """
    Monta o caminho S3 final da tabela de destino.

    Args:
        configuracao_catalogo_glue: Configuração do catálogo Glue.

    Returns:
        Caminho S3 base da gravação da tabela.
    """
    caminho_template = configuracao_catalogo_glue["s3_saida_parquet"]
    nome_tabela = configuracao_catalogo_glue["catalog_table_name_destino"]

    return f"{caminho_template}/{nome_tabela}/"


def _purge_particoes_destino(
    glue_context: Any,
    df_entrada: DataFrame,
    caminho_destino_s3: str,
    partition_keys: list[str],
    logger: logging.Logger,
) -> None:
    """
    Remove o conteúdo das partições que serão regravadas no destino.

    Args:
        glue_context: Contexto Glue utilizado para o purge no S3.
        df_entrada: DataFrame final que será persistido.
        caminho_destino_s3: Caminho S3 base de destino.
        partition_keys: Lista das chaves de partição da tabela.
        logger: Logger utilizado na execução.
    """
    colunas_particao = df_entrada.select(*partition_keys).distinct().collect()

    for linha_particao in colunas_particao:
        componentes = [
            f"{partition_key}={linha_particao[partition_key]}"
            for partition_key in partition_keys
        ]
        caminho_particao = f"{caminho_destino_s3}{'/'.join(componentes)}/"
        logger.info("Removendo conteudo existente da particao: %s", caminho_particao)
        glue_context.purge_s3_path(
            caminho_particao,
            {"retentionPeriod": 0},
        )


def gravar_catalogo_glue(
    glue_context: Any,
    df_entrada: DataFrame,
    args: dict,
    logger: logging.Logger | None = None,
) -> None:
    """
    Grava o DataFrame final no Glue Catalog e no caminho S3 configurado.

    Args:
        glue_context: Contexto Glue utilizado na escrita.
        df_entrada: DataFrame final que será persistido.
        args: Argumentos do job usados para resolver o destino.
        logger: Logger opcional da execução.
    """
    logger = logger or logging.getLogger(__name__)
    configuracao_catalogo_glue = _obter_configuracao_catalog_glue(args)
    partition_keys = _obter_partition_keys_destino(
        df_entrada,
        configuracao_catalogo_glue,
    )
    caminho_destino_s3 = _montar_caminho_destino_s3(configuracao_catalogo_glue)
    catalog_database = configuracao_catalogo_glue["catalog_database_destino"]
    catalog_table_name = configuracao_catalogo_glue["catalog_table_name_destino"]

    _purge_particoes_destino(
        glue_context,
        df_entrada,
        caminho_destino_s3,
        partition_keys,
        logger,
    )

    logger.info(
        "Gravando dados no Glue Catalog database=%s tabela=%s path=%s particoes=%s",
        catalog_database,
        catalog_table_name,
        caminho_destino_s3,
        partition_keys,
    )

    dynamic_frame_saida = DynamicFrame.fromDF(
        df_entrada, glue_context, "dynamic_frame_saida"
    )
    sink = glue_context.getSink(
        connection_type="s3",
        path=caminho_destino_s3,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=partition_keys,
        groupFiles=GROUP_FILES_MODE,
        groupSize=GROUP_SIZE_BYTES,
    )
    sink.setFormat(
        "parquet",
        useGlueParquetWriter=True,
        compression="snappy",
        blockSize=int(GROUP_SIZE_BYTES),
    )
    sink.setCatalogInfo(
        catalogDatabase=catalog_database,
        catalogTableName=catalog_table_name,
    )
    sink.writeFrame(dynamic_frame_saida)
