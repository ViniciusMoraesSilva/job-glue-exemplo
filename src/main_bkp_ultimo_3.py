"""Job Glue principal para leitura, processamento SQL e gravação de resultados."""

import logging
import sys
from typing import Any

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import GlueArgumentError, getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql.functions import monotonically_increasing_id
from pyspark.sql.session import SparkSession

from utils import (executar_consultas_sql, gravar_catalogo_glue,
                   obter_predicate_override_ddb)
from utils.config_destino_dados import obter_configuracao_io_destino

MSG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"
logging.basicConfig(
    level=logging.INFO,
    format=MSG_FORMAT,
    datefmt=DATETIME_FORMAT,
)
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

AWS_REGION = "us-east-2"


class JobGlue:
    """Orquestra o fluxo completo do job Glue."""

    def __init__(self) -> None:
        self.args = self.resolver_argumentos_job()
        self.predicates = self.resolver_argumento_predicates()
        self.usar_predicate_override_ddb = self.resolver_flag_predicate_override_ddb()
        self.sc, self.glue_context, self.spark, self.job, self.glue_client = (
            self.inicializar_o_contexto()
        )

    def resolver_argumentos_job(self) -> dict[str, str]:
        """
        Resolve os argumentos obrigatórios recebidos pelo job.

        Returns:
            Dicionário com os argumentos obrigatórios da execução.
        """
        return getResolvedOptions(
            sys.argv,
            [
                "JOB_NAME",  # Nome do Job a ser Executado
                "DATA_REF",  # Data de Referência da execxucao
                "TIPO_PROCESSAMENTO",  # Tipo de Processamento (producao, simulacao)
                "GLUE_SQL_LOCATION",  # Local dos scripts no S3
                "AMBIENTE",  # Ambiente de Execução (dev, hom, prd)
                "DBLOCAL",  # Utilizado para ativar database local em ambiente de dev e hom
            ],
        )

    def resolver_argumento_predicates(self) -> dict[str, str] | None:
        """
        Resolve predicates opcionais no formato ``tabela::predicate``.

        Returns:
            Dicionário de predicates por tabela ou ``None`` quando o argumento
            opcional não for informado.
        """
        try:
            predicates = getResolvedOptions(
                sys.argv,
                ["TABLE_PREDICATES"],
            )
            predicates_str = predicates["TABLE_PREDICATES"]
            resultado = {}

            for item in predicates_str.split(";"):
                item = item.strip()
                if not item:
                    continue

                if "::" not in item:
                    logger.warning(
                        "Predicate ignorado por formato invalido: %s. Use tabela::predicate",
                        item,
                    )
                    continue

                tabela, predicate = item.split("::", 1)
                tabela = tabela.strip()
                predicate = predicate.strip()

                if tabela and predicate:
                    resultado[tabela] = predicate

            return resultado if resultado else None
        except GlueArgumentError:
            return None

    def resolver_flag_predicate_override_ddb(self) -> bool:
        """
        Resolve a flag opcional que habilita override de predicate via DynamoDB.

        Returns:
            ``True`` quando o override estiver habilitado, senão ``False``.
        """
        try:
            argumentos = getResolvedOptions(sys.argv, ["USAR_PREDICATE_OVERRIDE_DDB"])
            valor = argumentos["USAR_PREDICATE_OVERRIDE_DDB"]
            return str(valor).strip().lower() == "true"
        except GlueArgumentError:
            return False

    def inicializar_o_contexto(
        self,
    ) -> tuple[SparkContext, GlueContext, SparkSession, Job, Any]:
        """
        Inicializa os contextos necessários do Spark e do Glue.

        Returns:
            Tupla contendo ``SparkContext``, ``GlueContext``, ``SparkSession``,
            instância de ``Job`` e client boto3 do Glue.
        """
        sc = SparkContext()
        glue_context = GlueContext(sc)
        spark = glue_context.spark_session
        job = Job(glue_context)
        glue_client = boto3.client("glue", region_name=AWS_REGION)
        return sc, glue_context, spark, job, glue_client

    def inicializar_rastreio_job(self) -> None:
        """
        Inicializa o rastreio da execução do job no Glue.
        """
        try:
            self.job.init(self.args["JOB_NAME"], self.args)
        except Exception:
            logger.exception("[INICIALIZAR_RASTREIO_JOB] Erro ao inicializar job")
            raise

    def buscar_predicate_override_ddb(self, table: str) -> str | None:
        """
        Busca um predicate override no DynamoDB para a tabela informada.

        Args:
            table: Nome lógico da tabela usada no fluxo.

        Returns:
            Predicate resolvido ou ``None`` quando não houver override aplicável.
        """
        if not self.usar_predicate_override_ddb:
            return None

        try:
            dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
            predicate = obter_predicate_override_ddb(
                dynamodb_resource=dynamodb_resource,
                job_name=self.args["JOB_NAME"],
                table_name=table,
                data_ref=self.args["DATA_REF"],
            )

            if predicate:
                logger.warning(
                    "Utilizando predicate override do DynamoDB para a tabela %s: %s",
                    table,
                    predicate,
                )
            else:
                logger.info(
                    "Nenhum predicate override encontrado no DynamoDB para a chamada %s#%s",
                    self.args["JOB_NAME"],
                    table,
                )

            return predicate
        except Exception as ex:
            logger.warning(
                "Falha ao consultar override de predicate no DynamoDB para a tabela %s. "
                "Executando fallback. detalhe=%s",
                table,
                ex,
            )
            return None

    def resolver_predicate_tabela(self, table: str, partition_padrao: str) -> str:
        """
        Resolve o predicate final de leitura para uma tabela.

        A ordem de prioridade é:
        1. override no DynamoDB, quando habilitado;
        2. override via argumento ``TABLE_PREDICATES``;
        3. predicate padrão da chamada.

        Args:
            table: Nome lógico da tabela.
            partition_padrao: Predicate padrão da chamada.

        Returns:
            Predicate final a ser usado na leitura.
        """
        predicate_override = self.buscar_predicate_override_ddb(table)
        if predicate_override:
            return predicate_override

        if self.predicates is not None and table in self.predicates:
            partition = self.predicates[table]
            logger.warning(
                "Utilizando predicates HARDCODE para a tabela %s: %s",
                table,
                partition,
            )
            return partition

        return partition_padrao

    def carregar_dados_glue(
        self,
        tipo_origem: str,
        table: str,
        description: str,
        database: str = None,
        partition: str = None,
        use_catalog: bool = True,
        caminho_s3: str = None,
        header: bool = True,
        delimiter: str = ",",
        infer_schema: bool = True,
        encoding: str = "UTF-8",
        quote: str = '"',
        escape: str = "\\",
    ) -> DataFrame:
        """
        Carrega dados em ``DataFrame`` a partir do Glue Catalog ou de CSV no S3.

        Args:
            tipo_origem: Tipo da origem, como ``catalog`` ou ``csv_s3``.
            table: Nome lógico da tabela/view no fluxo.
            description: Descrição amigável usada nos logs.
            database: Database do Glue Catalog quando a origem for ``catalog``.
            partition: Predicate base da leitura.
            use_catalog: Indica se o schema do catálogo deve ser usado na leitura.
            caminho_s3: Caminho do arquivo CSV no S3 quando a origem for ``csv_s3``.
            header: Indica se o CSV possui cabeçalho.
            delimiter: Delimitador do arquivo CSV.
            infer_schema: Define se o schema do CSV será inferido.
            encoding: Encoding do arquivo CSV.
            quote: Caractere de aspas do CSV.
            escape: Caractere de escape do CSV.

        Returns:
            DataFrame carregado da origem configurada.
        """
        predicate = self.resolver_predicate_tabela(table, partition)
        configuracao_io_glue = obter_configuracao_io_destino()
        group_files = configuracao_io_glue["group_files"]
        group_size_bytes = str(configuracao_io_glue["group_size_bytes"])

        if tipo_origem == "catalog":
            if not database:
                raise ValueError(
                    "O parametro 'database' e obrigatorio para tipo_origem='catalog'."
                )

            logger.info(
                "PARAMETROS UTILIZADOS NA LEITURA DO CATALOGO %s, %s, %s, %s",
                description,
                database,
                table,
                predicate,
            )

            parametros_leitura = {
                "database": f"{database}",
                "table_name": f"{table}",
                "useCatalogSchema": use_catalog,
                "additional_options": {
                    "groupFiles": group_files,
                    "groupSize": group_size_bytes,
                },
            }

            if predicate:
                parametros_leitura["push_down_predicate"] = predicate

            df = self.glue_context.create_data_frame.from_catalog(**parametros_leitura)
        elif tipo_origem == "csv_s3":
            if not caminho_s3:
                raise ValueError(
                    "O parametro 'caminho_s3' e obrigatorio para tipo_origem='csv_s3'."
                )

            logger.info(
                "PARAMETROS UTILIZADOS NA LEITURA DO CSV %s, %s, header=%s, delimiter=%s, infer_schema=%s",
                description,
                caminho_s3,
                header,
                delimiter,
                infer_schema,
            )

            dynamic_frame_csv = self.glue_context.create_dynamic_frame.from_options(
                connection_type="s3",
                connection_options={
                    "paths": [caminho_s3],
                    "groupFiles": group_files,
                    "groupSize": group_size_bytes,
                },
                format="csv",
                format_options={
                    "withHeader": header,
                    "separator": delimiter,
                    "quoteChar": quote,
                    "escaper": escape,
                    "inferSchema": infer_schema,
                    "encoding": encoding,
                },
            )
            df = dynamic_frame_csv.toDF()

            if predicate:
                logger.info(
                    "Aplicando filtro no CSV %s com o predicate: %s",
                    description,
                    predicate,
                )
                df = df.filter(predicate)
        else:
            raise ValueError("tipo_origem invalido. Use 'catalog' ou 'csv_s3'.")

        logger.info(
            "[+] Total de linhas lidos do datamesh do %s: %s",
            description,
            df.count(),
        )
        return df

    def carregar_catalogo(
        self,
        table: str,
        description: str,
        tipo_origem: str = "catalog",
        database: str = None,
        partition: str = None,
        caminho_s3: str = None,
        header: bool = True,
        delimiter: str = ",",
        infer_schema: bool = True,
        encoding: str = "UTF-8",
        quote: str = '"',
        escape: str = "\\",
        campos_duplicidade: list = None,
        use_catalog: bool = True,
    ) -> DataFrame:
        """
        Carrega uma fonte de dados, aplica deduplicação opcional e registra temp view.

        Args:
            table: Nome da temp view a ser registrada.
            description: Descrição amigável usada em log.
            tipo_origem: Tipo da origem de dados.
            database: Database do catálogo quando aplicável.
            partition: Predicate base da leitura.
            caminho_s3: Caminho do CSV no S3 quando aplicável.
            header: Indica se o CSV possui cabeçalho.
            delimiter: Delimitador do CSV.
            infer_schema: Define se o schema do CSV será inferido.
            encoding: Encoding do CSV.
            quote: Caractere de aspas do CSV.
            escape: Caractere de escape do CSV.
            campos_duplicidade: Colunas usadas na deduplicação.
            use_catalog: Indica se o schema do catálogo deve ser usado.

        Returns:
            DataFrame final carregado e registrado como temp view.
        """
        try:
            if (
                self.args["AMBIENTE"] != "prd"
                and self.args["DBLOCAL"].lower() == "true"
            ):
                logger.info("Carregando ambiente de teste, utilizando bases mockadas.")

            database_origem = (
                "dblocal"
                if tipo_origem == "catalog"
                and self.args["AMBIENTE"] != "prd"
                and self.args["DBLOCAL"].lower() == "true"
                else database
            )

            df = self.carregar_dados_glue(
                tipo_origem=tipo_origem,
                database=database_origem,
                table=table,
                partition=partition,
                description=description,
                use_catalog=use_catalog,
                caminho_s3=caminho_s3,
                header=header,
                delimiter=delimiter,
                infer_schema=infer_schema,
                encoding=encoding,
                quote=quote,
                escape=escape,
            )

            if campos_duplicidade is not None:
                if campos_duplicidade == ["*"]:
                    df = df.dropDuplicates()
                else:
                    df = df.dropDuplicates(campos_duplicidade)
                logger.info(
                    "[+] Total de linhas lidos do datamesh do %s DEPOIS DA REMOCAO DE DUPLICIDADE: %s",
                    description,
                    df.count(),
                )

            df.createOrReplaceTempView(table)

            return df

        except Exception:
            logger.exception("[CARREGAR_FONTES_DADOS] Erro ao carregar fonte")
            raise

    def montar_fontes(self) -> list[dict[str, Any]]:
        """
        Monta a lista declarativa de fontes de dados da execução atual.

        Returns:
            Lista de definições de fonte compatíveis com ``carregar_catalogo``.
        """
        data_ref = self.args["DATA_REF"]
        predicate = f"data_base = '{data_ref}'"

        return [
            {
                "table": "tabela_contrato",
                "description": "Tabela de Contrato",
                "database": "data_base_dev",
                "partition": predicate,
                "tipo_origem": "catalog",
            },
            # {
            #     "table": "tabela_contrato",
            #     "description": "Tabela de Contrato",
            #     "database": "data_base_dev",
            #     "partition": predicate,
            #     "caminho_s3": (
            #         "s3://bucket-dev-975822148093-us-east-2-an/csv/tabela_contrato.csv"
            #     ),
            #     "tipo_origem": "csv_s3",
            # }
        ]

    def carregar_fontes(self) -> None:
        """
        Carrega as fontes necessárias e registra as temp views do fluxo.
        """
        try:
            for fonte in self.montar_fontes():
                logger.info(
                    "Carregando fonte com os parametros %s",
                    fonte,
                )
                self.carregar_catalogo(**fonte)

        except Exception:
            logger.exception("[CARREGAR_FONTES] Erro ao executar job")
            raise

    def executar_consultas(self) -> DataFrame:
        """
        Executa as consultas SQL do fluxo e retorna o DataFrame final.

        Returns:
            DataFrame final resultante das consultas SQL.
        """
        try:
            pquery = self.args["GLUE_SQL_LOCATION"] + "/src/sql/consultas.sql"

            df = executar_consultas_sql(self.spark, pquery).withColumn(
                "chave_processamento_registro", monotonically_increasing_id()
            )

            return df

        except Exception:
            logger.exception("[EXECUTAR_CONSULTAS] Erro ao executar job")
            raise

    def gravar_resultado(self, df_entrada: DataFrame) -> None:
        """
        Grava o resultado final no destino configurado no Glue Catalog.

        Args:
            df_entrada: DataFrame final a ser persistido.
        """
        try:
            gravar_catalogo_glue(self.glue_context, df_entrada, self.args, logger)
        except Exception:
            logger.exception("[GRAVAR_RESULTADO] Erro ao executar job")
            raise

    def executar_fluxo_de_processamento(self) -> None:
        """Executa o fluxo principal do job em três etapas."""
        self.inicializar_rastreio_job()

        logger.info("===Etapa 1: Carregando fontes===")
        self.carregar_fontes()
        logger.info("****Etapa 1: Fontes carregadas com sucesso****")

        logger.info("===Etapa 2: Executando consultas===")
        df = self.executar_consultas()
        logger.info("****Etapa 2: Consultas executadas com sucesso****")

        logger.info("===Etapa 3: Gravando resultado===")
        self.gravar_resultado(df)
        logger.info("****Etapa 3: Resultado gravado com sucesso****")


if __name__ == "__main__":
    job = JobGlue()
    job.executar_fluxo_de_processamento()
