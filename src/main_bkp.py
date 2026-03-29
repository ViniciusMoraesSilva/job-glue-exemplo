import ast
import logging
import sys
import traceback

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import monotonically_increasing_id

from utils import executar_consultas_sql, gravar_catalogo_glue

MSG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"
logging.basicConfig(format=MSG_FORMAT, datefmt=DATETIME_FORMAT)
logger = logging.getLogger("import_credito")
logger.setLevel(logging.INFO)


class JobGlue:
    def __init__(self) -> None:
        self.args = self.resolver_argumentos_job()
        self.predicates = self.resolver_argumento_predicates()
        self.sc, self.glue_context, self.spark, self.job, self.glue_client = (
            self.inicializar_o_contexto()
        )

    def resolver_argumentos_job(self) -> dict:
        """
        Resolver os argumentos recebidos pelo job para o fluxo
        de processamento.

        Returns:
            (dict): Dicionario contendo os argumentos
                    do job de execucao em questao
        """
        return getResolvedOptions(
            sys.argv,
            [
                "JOB_NAME",  # Nome do Job a ser Executado
                "DATA_REF",  # Data de Referência da execxucao
                "TIPO_PROCESSAMENTO",  # Tipo de Processamento (producao, simulacao)
                "GLUE_SQL_LOCATION",  # Local dos scripts no S3
                "SERVICO",  # Nome do Serviço
                "AMBIENTE",  # Utilizado no Salva Tabela
                "ROLE_GLUE",  # Utilizado no Salva Tabela
                "ETAPA",  # Utilizado no Salva Tabela
                "CARTEIRA",  # Utilizado no Salva Tabela
                "PERIODICIDADE",  # Utilizado no Salva Tabela
            ],
        )

    def resolver_argumento_predicates(self):
        """
        Resolver os argumentos de predicates recebidos pelo job para o fluxo
        de processamento.

        Returns:
            (dict): Dicionario contendo os argumentos
                    do job de execucao em questao
        """
        try:
            predicates = getResolvedOptions(
                sys.argv,
                ["TablePredicates"],
            )
            return ast.literal_eval(predicates["TablePredicates"])
        except:
            return None

    def resolver_argumento_versao_adicional_777(self):
        """
        Resolver o argumento opcional versaoAdicional777 recebido pelo job.
        O argumento deve conter os campos: origem, versao, codigo_origem_dado e data_referencia_posicao
        no fpromato: "origem:valor;versao:valor;codigo_origem_dado:valor;data_referencia_posicao:valor"

        Returns:
            (dict): Dicionário contendo os campos da versão adicional ou None se não fornecido
        """
        try:
            versao_adicional = getResolvedOptions(sys.argv, ["versaoAdicional777"])
            versao_str = versao_adicional["versaoAdicional777"]

            # Parsear o argumento no formato "chave:valor;chave:valor"
            resultado = {}
            for item in versao_str.split(";"):
                if ":" in item:
                    chave, valor = item.split(":", 1)
                    resultado[chave.strip()] = valor.strip()

            # Validar se todas as chaves necessárias estão presentes
            chaves_necessarias = [
                "origem",
                "versao",
                "codigo_origem_dado",
                "data_referencia_posicao",
            ]
            for chave in chaves_necessarias:
                if chave not in resultado:
                    logger.warning(
                        f"Chave '{chave}' não encontrada no argumento versaoAdicional777"
                    )
                    resultado[chave] = None

            return resultado
        except:
            return None

    def inicializar_o_contexto(self) -> tuple:
        """
        Inicializar os contextos do spark, glue, alem da
        sessao do spark e instanciacao da classe Job, res
        ponsavel pelo rastreio da execucao do mesmo.

        Returns:
            glueContext (GlueContext): Classe que retorna o
                                       contexto do Glue. Responsavel pela
                                       construcao das estruturas de Dynamic
                                       Frame de leitura e de escrita.
            spark (SparkSession): Sessao spark. Responsavel
                                  por realizar as manipulacoes em estru
                                  turas de dados quando o necessitam de
                                  interacoes com a API Spark.
            job (Job): Classe que instancia o job, responsavel
                       pelo rastreio de inicio, meio e fim do
                       job. Necessario para o uso de job-bookmarks.
                       Ref: https://docs.aws.amazon.com/glue/latest/dg
                       /monitor-continuations.html
        """
        sc = SparkContext()
        glue_context = GlueContext(sc)
        spark = glue_context.spark_session
        job = Job(glue_context)
        glue_client = boto3.client("glue", region_name="sa-east-1")
        return sc, glue_context, spark, job, glue_client

    def inicializar_rastreio_job(self) -> bool:
        """
        Inicializar o monitoramento e rastreio do job.
        O job.init() realiza a rastreio do job em execucao.
        Esse rastreio esta ligado diretamente ao nome passado
        para a funcao job.init().

        Parameters:
            job_glue (Job): Instancia de classe de job que esta
                            executando.
            args (dict): Dicionario de argumentos do job.
            lista_chaves_args_desejadas (list): Lista de strings que
                            sao as chaves do dicionario de args. Ao passar
                            as chaves desejadas, elas serao concatenadas ao
                            primeiro argumento que formara o nome do plano
                            de monitoramento no job init.
            sufixo_nome_execucao (str): String de sufixo para ser
                            concatenada ao nome do job.
        """
        try:
            nome_plano_execucao = self.args["JOB_NAME"]

            # Inicializando job
            self.job.init(nome_plano_execucao, self.args)
            return True
        except Exception as ex:
            logger.error(
                f"""[INICIALIZAR_RASTREIO_JOB] Erro ao executar job
                excecao: {ex}, detalhes: {traceback.print_exc()}"""
            )
            raise ex

    def carregar_dados_glue(
        self, database, table, partition, description, use_catalog=True
    ):
        """
        Função para carregar dados do Glue Catalog com base nos parâmetros fornecidos.
        """
        if self.predicates is not None:
            if table in self.predicates:
                partition = self.predicates[table]
                print(
                    f"Utilizando predicates HARDCODE para a tabela {table}: {partition}"
                )

        print(
            f"""PARAMETROS UTILIZADOS NA LEITURA DA BASE {description}, {database}, {table}, {partition}"""
        )

        parametros_leitura = {
            "database": f"{database}",
            "table_name": f"{table}",
        }

        if partition:
            parametros_leitura["push_down_predicate"] = f"{partition}"

        dynamic_frame = self.glue_context.create_dynamic_frame.from_catalog(
            **parametros_leitura
        )
        df = dynamic_frame.toDF()

        print(f"[+] Total de linhas lidos do datamesh do {description}: {df.count()}")
        return df

    def carregar_catalogo(
        self,
        database: str,
        table: str,
        partition: str,
        description: str,
        campos_duplicidade: list = None,
        useCatalog: bool = False,
    ) -> DynamicFrame:
        """
        Leitura das bases do mesh e geração de dynamic frames
        :glue_context: lib glue
        :database: nome do database
        :table: nome da tabela
        :partition: qual a particao
        :spark: context spark
        """
        try:
            # Utilização de databases local em desenvolvimento e homologação
            if self.args["AMBIENTE"] in ("dev", "hom"):
                print("Carregando ambiente de teste, utilizando bases mockadas.")

            df = self.carregar_dados_glue(
                "dblocal" if self.args["AMBIENTE"] in ("dev", "hom") else database,
                table,
                partition,
                description,
                useCatalog,
            )

            if campos_duplicidade is not None:
                if campos_duplicidade == ["*"]:
                    df = df.dropDuplicates()
                else:
                    df = df.dropDuplicates(campos_duplicidade)
                print(
                    f"[+] Total de linhas lidos do datamesh do {description} DEPOIS DA REMOCAO DE DUPLICIDADE: {df.count()}"
                )

            df.createGlobalTempView(table)

            return df

        except Exception as ex:
            logger.error(
                f"""[LER_BASES_MESH] Erro ao executar job
                excecao: {ex}, detalhes: {traceback.print_exc()}"""
            )
            raise ex

    def ler_batimento_contabil_credito(self, DATA_REF):
        """KI8 - BATIMENTO CONTABIL"""
        DataBase = "db_corp_gestaodefinancas_recepcaocarteirasbrgaap_sot_01"
        Tabela = "tbki8777_controle_batimento_mensal"
        Particao = f"data_referencia_posicao = '{DATA_REF}'"
        DescricaoBase = "KI8 - BATIMENTO CONTABIL"
        df = self.carregar_catalogo(
            database=DataBase,
            table=Tabela,
            partition=Particao,
            description=DescricaoBase,
        )

        df = df.filter(df.codigo_origem_dado != "GP5")

        listaFiltroVersaoKi8tmp = df.select("versao").distinct().collect()
        listaFiltroVersaoKi8 = []

        for i in listaFiltroVersaoKi8tmp:
            listaFiltroVersaoKi8.append(str(i[0]))

        filtroVersao = "','".join(listaFiltroVersaoKi8)
        print(f"VERSOES LIDAS DA 777 ,: {filtroVersao}")

        self.args["filtroVersaoKi8"] = filtroVersao

    def carregar_fontes(self):
        """
        Carrega as fontes de dados necessarias e gera as tempviews do fluxo.
        """
        try:
            DATA_REF = self.args["DATA_REF"]
            self.ler_batimento_contabil_credito(DATA_REF)

            """ KI8 - RECEPCAO DE CARTEIRA DE CREDITO"""
            DataBase = "db_corp_gestaodefinancas_recepcaocarteirasbrgaap_sot_01"
            Tabela = "tbki8005_ctrt_cred_mensal"
            Particao = f"data_referencia_posicao = '{DATA_REF}' AND versao IN ('{self.args['filtroVersaoKi8']}')"
            DescricaoBase = "KI8 - RECEPCAO DE CARTEIRAS"
            self.carregar_catalogo(
                database=DataBase,
                table=Tabela,
                partition=Particao,
                description=DescricaoBase,
            )

            """CR6 - DE-PARA DE CONTRATOS ITAU X IBBA"""
            DataBase = "db_corp_gestaoderiscos_spddcloudatacado_sor_01"
            Tabela = "tbcr6001_dpar_ctrt_itau_ibba"
            Particao = f"periodicidade = 'M' and data_base like '{DATA_REF}%'"
            DescricaoBase = "CR6 - CONTRATOS IBBA"
            self.carregar_catalogo(
                database=DataBase,
                table=Tabela,
                partition=Particao,
                description=DescricaoBase,
            )

            """PRODUTO FAMILIA - N03/KI8"""
            DataBase = "db_corp_gestaodefinancas_recepcaocarteirasbrgaap_sot_01"
            Tabela = "tbki8014_marcacao_familia_produto_no3"
            Particao = f"data_referencia_posicao = '{DATA_REF}'"
            DescricaoBase = "NO3/KI8 - PRODUTO FAMILIA NO3"
            self.carregar_catalogo(
                database=DataBase,
                table=Tabela,
                partition=Particao,
                description=DescricaoBase,
            )

            """V9 - MODELO NEGOCIO """
            DataBase = "db_corp_catalogodeprodutos_catalogoprodutos_sor_01"
            Tabela = "tbv9003_carc_prod_opel"
            Particao = ""
            DescricaoBase = "V9 - MODELO NEGOCIO"
            self.carregar_catalogo(
                database=DataBase,
                table=Tabela,
                partition=Particao,
                description=DescricaoBase,
                campos_duplicidade=["cod_prod_opel"],
            )

            """FW5 - ATIVOS PROBLEMATICOS"""
            DataBase = "db_corp_gestaoderiscos_ativosproblematicos_spec_01"
            Tabela = "fw5_spec_mrc_atv_prbm_mensal"
            Particao = f"ano_mes = '{DATA_REF}' AND versao IN ('{self.args['filtroVersaoKi8']}')"
            DescricaoBase = "FW5 - ATIVOS PROBLEMATICOS"
            self.carregar_catalogo(
                database=DataBase,
                table=Tabela,
                partition=Particao,
                description=DescricaoBase,
                campos_duplicidade=["*"],
            )

        except Exception as ex:
            logger.error(
                f"""[CARREGAR_FONTES] Erro ao executar job
                excecao: {ex}, detalhes: {traceback.print_exc()}"""
            )
            raise ex

    def executar_consultas(self) -> DynamicFrame:
        """
        Executa as consultas SQL do fluxo e retorna o DataFrame final.

        Parameters:
            args (dict): Dicionario de argumentos com os nomes
                         necessarios das origens dos dados. Esses argu-
                         mentos sao os parametros enviados ao job.
            glue_context (GlueContext): Contexto do glue
        Returns:
            lista_tabelas_temp (DynamicFrame): Tabela de retorno
        """
        try:
            pquery = self.args["GLUE_SQL_LOCATION"] + "/src/sql/consultas.sql"

            df = executar_consultas_sql(self.spark, pquery).withColumn(
                "chave_processamento_registro", monotonically_increasing_id()
            )  # CRIA CHAVE UNICA PARA PROCESSAMENTO

            return df

        except Exception as ex:
            logger.error(
                f"""[EXECUTAR_CONSULTAS] Erro ao executar job
                excecao: {ex}, detalhes: {traceback.print_exc()}"""
            )
            raise ex

    def gravar_resultado(self, df_entrada) -> bool:
        """
        Função responsável por gravar o resultado final no destino configurado.
        """
        try:
            gravar_catalogo_glue(self.glue_context, df_entrada, self.args, logger)

            return True
        except Exception as ex:
            logger.error(
                f"""[GRAVAR_RESULTADO] Erro ao executar job
                excecao: {ex}, detalhes: {traceback.print_exc()}"""
            )
            raise ex

    def executar_fluxo_de_processamento(self):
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
