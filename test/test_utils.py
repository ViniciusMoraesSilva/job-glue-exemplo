"""Testes unitários dos utilitários do projeto com pytest."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest import mock

from test._dependency_stubs import install_dependency_stubs

install_dependency_stubs()
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from utils.executar_consultas_sql import (  # noqa: E402
    _separar_consultas_sql,
    executar_consultas_sql,
)
from utils.gravar_catalogo_glue import (  # noqa: E402
    GROUP_SIZE_BYTES,
    _montar_caminho_destino_s3,
    _obter_partition_keys_destino,
    gravar_catalogo_glue,
)
from utils.obter_predicate_override_ddb import obter_predicate_override_ddb  # noqa: E402


def test_separar_consultas_sql_remove_trechos_vazios() -> None:
    consultas = _separar_consultas_sql("select 1;; select 2;  ;")

    assert consultas == ["select 1", "select 2"]


def test_executar_consultas_sql_executa_e_registra_views(tmp_path: Path) -> None:
    arquivo_sql = tmp_path / "queries.sql"
    arquivo_sql.write_text("select 1;select 2;", encoding="utf-8")

    dataframe_1 = mock.Mock()
    dataframe_2 = mock.Mock()
    spark = mock.Mock()
    spark.sql.side_effect = [dataframe_1, dataframe_2]

    resultado = executar_consultas_sql(spark, str(arquivo_sql))

    assert resultado is dataframe_2
    dataframe_1.createOrReplaceTempView.assert_called_once_with("query_temp_1")
    dataframe_2.createOrReplaceTempView.assert_called_once_with("query_temp_2")


def test_retorna_predicate_quando_item_esta_habilitado() -> None:
    tabela = mock.Mock()
    tabela.get_item.return_value = {
        "Item": {"enabled": True, "predicate": "data_base = '202501'"}
    }
    dynamodb_resource = mock.Mock()
    dynamodb_resource.Table.return_value = tabela

    predicate = obter_predicate_override_ddb(
        dynamodb_resource=dynamodb_resource,
        job_name="job",
        table_name="tabela_contrato",
        data_ref="202501",
    )

    assert predicate == "data_base = '202501'"


def test_retorna_none_quando_item_esta_desabilitado() -> None:
    tabela = mock.Mock()
    tabela.get_item.return_value = {"Item": {"enabled": False}}
    dynamodb_resource = mock.Mock()
    dynamodb_resource.Table.return_value = tabela

    predicate = obter_predicate_override_ddb(
        dynamodb_resource=dynamodb_resource,
        job_name="job",
        table_name="tabela_contrato",
        data_ref="202501",
    )

    assert predicate is None


def test_obter_partition_keys_destino_valida_colunas_existentes() -> None:
    df_entrada = mock.Mock()
    df_entrada.columns = ["data_base", "valor"]

    partition_keys = _obter_partition_keys_destino(
        df_entrada,
        {"partition_keys_destino": ["data_base"]},
    )

    assert partition_keys == ["data_base"]


def test_montar_caminho_destino_s3_concatena_tabela() -> None:
    caminho = _montar_caminho_destino_s3(
        {
            "s3_saida_parquet": "s3://bucket-dev",
            "catalog_table_name_destino": "import_credito",
        }
    )

    assert caminho == "s3://bucket-dev/import_credito/"


def test_group_size_bytes_representa_128mb() -> None:
    assert GROUP_SIZE_BYTES == "134217728"


@mock.patch("utils.gravar_catalogo_glue.DynamicFrame")
@mock.patch("utils.gravar_catalogo_glue._obter_configuracao_catalog_glue")
def test_gravar_catalogo_glue_escreve_no_sink(
    mock_obter_configuracao_catalog_glue: mock.Mock,
    mock_dynamic_frame: mock.Mock,
) -> None:
    mock_obter_configuracao_catalog_glue.return_value = {
        "partition_keys_destino": ["data_base"],
        "s3_saida_parquet": "s3://bucket-dev",
        "catalog_table_name_destino": "import_credito",
        "catalog_database_destino": "data_base_dev",
    }

    linha_particao = {"data_base": "202501"}
    select_result = mock.Mock()
    select_result.distinct.return_value.collect.return_value = [linha_particao]

    df_entrada = mock.Mock()
    df_entrada.columns = ["data_base", "valor"]
    df_entrada.select.return_value = select_result
    df_entrada.count.return_value = 10

    sink = mock.Mock()
    glue_context = mock.Mock()
    glue_context.getSink.return_value = sink

    gravar_catalogo_glue(
        glue_context=glue_context,
        df_entrada=df_entrada,
        args={"AMBIENTE": "dev"},
    )

    glue_context.purge_s3_path.assert_called_once_with(
        "s3://bucket-dev/import_credito/data_base=202501/",
        {"retentionPeriod": 0},
    )
    glue_context.getSink.assert_called_once_with(
        connection_type="s3",
        path="s3://bucket-dev/import_credito/",
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=["data_base"],
        groupFiles="inPartition",
        groupSize=GROUP_SIZE_BYTES,
    )
    sink.setFormat.assert_called_once_with(
        "parquet",
        useGlueParquetWriter=True,
        compression="snappy",
        blockSize=int(GROUP_SIZE_BYTES),
    )
    sink.setCatalogInfo.assert_called_once_with(
        catalogDatabase="data_base_dev",
        catalogTableName="import_credito",
    )
    sink.writeFrame.assert_called_once()
