"""Testes unitários do módulo principal do job Glue com pytest."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest import mock

from test._dependency_stubs import install_dependency_stubs

install_dependency_stubs()
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import main  # noqa: E402


def test_resolver_argumento_predicates_retorna_dicionario() -> None:
    job = main.JobGlue.__new__(main.JobGlue)

    with mock.patch.object(
        main,
        "getResolvedOptions",
        return_value={
            "TABLE_PREDICATES": (
                "tabela_contrato::data_base = '202501';"
                "tabela_cliente::sigla = 'A'"
            )
        },
    ):
        predicates = job.resolver_argumento_predicates()

    assert predicates == {
        "tabela_contrato": "data_base = '202501'",
        "tabela_cliente": "sigla = 'A'",
    }


def test_resolver_predicate_tabela_prioriza_override_ddb() -> None:
    job = main.JobGlue.__new__(main.JobGlue)
    job.predicates = {"tabela_contrato": "data_base = '202501'"}
    job.buscar_predicate_override_ddb = mock.Mock(return_value="sigla = 'A'")

    predicate = job.resolver_predicate_tabela(
        "tabela_contrato",
        "data_base = '202412'",
    )

    assert predicate == "sigla = 'A'"


def test_resolver_predicate_tabela_usa_predicate_argumento() -> None:
    job = main.JobGlue.__new__(main.JobGlue)
    job.predicates = {"tabela_contrato": "data_base = '202501'"}
    job.buscar_predicate_override_ddb = mock.Mock(return_value=None)

    predicate = job.resolver_predicate_tabela(
        "tabela_contrato",
        "data_base = '202412'",
    )

    assert predicate == "data_base = '202501'"


def test_montar_fontes_retorna_lista_declarativa() -> None:
    job = main.JobGlue.__new__(main.JobGlue)
    job.args = {"DATA_REF": "202501"}

    fontes = job.montar_fontes()

    assert len(fontes) == 1
    assert fontes[0]["table"] == "tabela_contrato"
    assert fontes[0]["partition"] == "data_base = '202501'"
    assert fontes[0]["tipo_origem"] == "csv_s3"


def test_carregar_fontes_itera_sobre_montar_fontes() -> None:
    job = main.JobGlue.__new__(main.JobGlue)
    job.montar_fontes = mock.Mock(
        return_value=[
            {"table": "tabela_1", "description": "Tabela 1"},
            {"table": "tabela_2", "description": "Tabela 2"},
        ]
    )
    job.carregar_catalogo = mock.Mock()

    job.carregar_fontes()

    assert job.carregar_catalogo.call_count == 2
    job.carregar_catalogo.assert_any_call(
        table="tabela_1",
        description="Tabela 1",
    )
    job.carregar_catalogo.assert_any_call(
        table="tabela_2",
        description="Tabela 2",
    )


def test_carregar_dados_glue_catalog_passa_group_files_e_group_size() -> None:
    job = main.JobGlue.__new__(main.JobGlue)
    job.resolver_predicate_tabela = mock.Mock(return_value="data_base = '202501'")
    job.glue_context = mock.Mock()
    dataframe = mock.Mock()
    job.glue_context.create_data_frame.from_catalog.return_value = dataframe

    with mock.patch.object(
        main,
        "obter_configuracao_io_glue",
        return_value={"group_files": "inPartition", "group_size_bytes": 134217728},
    ):
        resultado = job.carregar_dados_glue(
            tipo_origem="catalog",
            table="tabela_contrato",
            description="Tabela de Contrato",
            database="data_base_dev",
            partition="data_base = '202412'",
        )

    assert resultado is dataframe
    job.glue_context.create_data_frame.from_catalog.assert_called_once_with(
        database="data_base_dev",
        table_name="tabela_contrato",
        useCatalogSchema=True,
        additional_options={
            "groupFiles": "inPartition",
            "groupSize": "134217728",
        },
        push_down_predicate="data_base = '202501'",
    )


def test_carregar_dados_glue_csv_usa_dynamic_frame_com_grouping() -> None:
    job = main.JobGlue.__new__(main.JobGlue)
    job.resolver_predicate_tabela = mock.Mock(return_value="data_base = '202501'")
    job.glue_context = mock.Mock()
    dynamic_frame = mock.Mock()
    dataframe = mock.Mock()
    dynamic_frame.toDF.return_value = dataframe
    job.glue_context.create_dynamic_frame.from_options.return_value = dynamic_frame

    with mock.patch.object(
        main,
        "obter_configuracao_io_glue",
        return_value={"group_files": "inPartition", "group_size_bytes": 134217728},
    ):
        resultado = job.carregar_dados_glue(
            tipo_origem="csv_s3",
            table="tabela_contrato",
            description="Tabela CSV",
            caminho_s3="s3://bucket/csv/tabela_contrato.csv",
        )

    assert resultado is dataframe.filter.return_value
    job.glue_context.create_dynamic_frame.from_options.assert_called_once_with(
        connection_type="s3",
        connection_options={
            "paths": ["s3://bucket/csv/tabela_contrato.csv"],
            "groupFiles": "inPartition",
            "groupSize": "134217728",
        },
        format="csv",
        format_options={
            "withHeader": True,
            "separator": ",",
            "quoteChar": '"',
            "escaper": "\\",
            "inferSchema": True,
            "encoding": "UTF-8",
        },
    )
    dataframe.filter.assert_called_once_with("data_base = '202501'")
