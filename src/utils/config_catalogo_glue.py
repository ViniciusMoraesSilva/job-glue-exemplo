"""Leitura centralizada da configuração de catálogo e I/O do Glue."""

from __future__ import annotations

import json
from pathlib import Path

CONFIG_CATALOGO_GLUE_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "config_catalogo_glue.json"
)


def carregar_config_catalogo_glue() -> dict:
    """
    Carrega o arquivo JSON de configuração do catálogo Glue.

    Returns:
        Dicionário com a configuração completa do catálogo Glue.
    """
    if not CONFIG_CATALOGO_GLUE_PATH.exists():
        raise FileNotFoundError(
            "Arquivo de configuracao do catalogo Glue nao encontrado: "
            f"{CONFIG_CATALOGO_GLUE_PATH}"
        )

    with CONFIG_CATALOGO_GLUE_PATH.open(encoding="utf-8") as arquivo_config:
        return json.load(arquivo_config)


def obter_configuracao_catalogo_glue(args: dict) -> dict:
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

    configuracao = carregar_config_catalogo_glue()
    defaults = configuracao.get("defaults")
    if not defaults:
        raise ValueError(
            "Bloco defaults nao encontrado na configuracao do catalogo Glue."
        )

    try:
        configuracao_especifica = configuracao["ambientes"][ambiente]
    except KeyError as exc:
        raise ValueError(
            f"Configuracao de catalogo Glue nao encontrada para ambiente={ambiente}."
        ) from exc

    return {**defaults, **configuracao_especifica}


def obter_configuracao_io_glue() -> dict:
    """
    Resolve a configuração técnica de leitura e escrita do Glue.

    Returns:
        Dicionário com os parâmetros técnicos compartilhados de I/O do Glue.
    """
    configuracao = carregar_config_catalogo_glue()
    io_defaults = configuracao.get("io_defaults")

    if not io_defaults:
        raise ValueError(
            "Bloco io_defaults nao encontrado na configuracao do catalogo Glue."
        )

    campos_obrigatorios = [
        "group_files",
        "group_size_bytes",
        "use_glue_parquet_writer",
        "compression",
        "block_size_bytes",
    ]
    campos_faltantes = [
        campo for campo in campos_obrigatorios if campo not in io_defaults
    ]
    if campos_faltantes:
        raise ValueError(
            "Campos obrigatorios ausentes em io_defaults: "
            + ", ".join(campos_faltantes)
        )

    return io_defaults
