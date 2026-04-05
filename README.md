# Job Glue

Job Glue para:
- carregar origens do Glue Catalog e/ou CSV no S3
- registrar temp views no Spark
- executar consultas SQL sequenciais
- gravar o resultado final no Glue Catalog ou em CSV no S3

## Fluxo do serviço

O fluxo atual do job é:

1. resolver argumentos obrigatórios e opcionais do Glue Job
2. carregar as origens declaradas em [`src/config/config_origem_dados.json`](/Users/macbookpro/Documents/git/jobglue/src/config/config_origem_dados.json)
3. aplicar placeholders permitidos nos campos textuais das origens
4. registrar cada origem como temp view no Spark
5. executar as consultas em [`src/sql/consultas.sql`](/Users/macbookpro/Documents/git/jobglue/src/sql/consultas.sql)
6. gravar o `DataFrame` final conforme [`src/config/config_destino_dados.json`](/Users/macbookpro/Documents/git/jobglue/src/config/config_destino_dados.json)

## Funcionalidades atuais

- Leitura de origem via Glue Catalog
- Leitura de origem via CSV no S3
- Resolução de placeholders no JSON de origens
- Override de predicate por argumento `TABLE_PREDICATES`
- Override de predicate por DynamoDB com preload único por execução quando `USAR_PREDICATE_OVERRIDE_DDB=true`
- Suporte a `DBLOCAL=true` fora de `prd` para trocar a `database` de leitura para `dblocal`
- Escrita final no Glue Catalog em Parquet particionado
- Escrita final em CSV no S3 com nome fixo de arquivo
- Atualização do Glue Catalog no modo `catalogo`
- Execução de múltiplas consultas SQL em sequência, criando `query_temp_1`, `query_temp_2`, etc.

## Argumentos do job

Argumentos obrigatórios:

- `JOB_NAME`
- `DATA_REF`
- `TIPO_PROCESSAMENTO`
- `GLUE_SQL_LOCATION`
- `AMBIENTE`
- `DBLOCAL`

Argumentos opcionais:

- `TABLE_PREDICATES`
  - formato: `tabela::predicate;tabela_2::predicate`
- `USAR_PREDICATE_OVERRIDE_DDB`
  - valores esperados: `true` ou `false`

## Prioridade de resolução de predicate

Para cada origem lida, o job resolve o predicate nesta ordem:

1. valor informado em `TABLE_PREDICATES`
2. valor carregado do DynamoDB, quando `USAR_PREDICATE_OVERRIDE_DDB=true`
3. `filtro_origem` declarado no `config_origem_dados.json`

Exemplo:

```text
TABLE_PREDICATES=tabela_contrato::data_base = '202501'
```

Se existir também um override da mesma tabela no DynamoDB, o valor do argumento
`TABLE_PREDICATES` continua vencendo.

## Contrato do DynamoDB para override de predicate

Quando `USAR_PREDICATE_OVERRIDE_DDB=true`, o job faz uma única leitura no
DynamoDB no início da execução e guarda o resultado em memória para reutilizar
nas leituras seguintes.

Tabela usada:

- `glue_predicate_overrides`

Chave do item:

- `pk = DATA_REF`
- `sk = JOB_NAME`

JSON de exemplo:

```json
{
  "pk": "202501",
  "sk": "nome_do_job",
  "enabled": true,
  "predicates": {
    "tabela_contrato": "data_base = '202501'",
    "tabela_cliente": "sigla = 'A'"
  }
}
```

Como preencher esse item no DynamoDB:

- `pk`
  - use a `DATA_REF` da execução
  - exemplo: `"202501"`
- `sk`
  - use exatamente o `JOB_NAME` do Glue Job
  - exemplo: `"nome_do_job"`
- `enabled`
  - `true` para ativar os overrides do item
  - `false` para manter o item cadastrado, mas sem uso pelo job
- `predicates`
  - é um mapa no formato `tabela -> predicate`
  - cada chave deve ser o nome lógico da tabela/view usado no fluxo
  - cada valor deve ser o predicate completo que será aplicado na leitura

Exemplo comentado:

```json
{
  "pk": "202501",
  "sk": "nome_do_job",
  "enabled": true,
  "predicates": {
    "tabela_contrato": "data_base = '202501'",
    "tabela_cliente": "sigla = 'A'"
  }
}
```

Leitura do exemplo:

- para a execução com `DATA_REF=202501` e `JOB_NAME=nome_do_job`
- se a tabela `tabela_contrato` for carregada e não houver override em `TABLE_PREDICATES`, o job usará:
  - `data_base = '202501'`
- se a tabela `tabela_cliente` for carregada e não houver override em `TABLE_PREDICATES`, o job usará:
  - `sigla = 'A'`

Regras:

- se o item não existir, o job faz fallback normal
- se `enabled` for `false`, o job ignora o item
- se a tabela não existir dentro de `predicates`, o job usa o próximo fallback
- o job não consulta mais o DynamoDB uma vez por tabela no código atual

## Placeholder suportados em `config_origem_dados.json`

Os campos string das origens podem usar placeholders no padrão `Formatter`, por exemplo:

```json
"filtro_origem": "data_base = '{DATA_REF}'"
```

Placeholders suportados hoje:

- `{DATA_REF}`
- `{DATA_ATUAL}`
- `{ANO_DATA_REF}`
- `{MES_DATA_REF}`
- `{ANO_MES_DATA_REF}`
- `{MES_ANTERIOR}`
- `{ANO_MES_ANTERIOR}`

Regras:

- `DATA_REF` aceita `YYYYMM` ou `YYYYMMDD`
- placeholder desconhecido gera erro de execução
- os placeholders são resolvidos antes da carga das origens

## Configuração de origem

Arquivo principal:
- [`src/config/config_origem_dados.json`](/Users/macbookpro/Documents/git/jobglue/src/config/config_origem_dados.json)

Arquivo de exemplo:
- [`src/config/config_origem_dados_exemplo.json`](/Users/macbookpro/Documents/git/jobglue/src/config/config_origem_dados_exemplo.json)

Estrutura atual:

```json
{
  "catalogo": {
    "group_files": "inPartition",
    "group_size_bytes": 134217728,
    "fontes": []
  },
  "csv": {
    "fontes": []
  }
}
```

### Bloco `catalogo`

Campos do bloco:

- `group_files`
  - usado na leitura das origens
  - exemplo: `"inPartition"`
- `group_size_bytes`
  - usado na leitura das origens
  - exemplo: `134217728`
- `fontes`
  - lista de origens do Glue Catalog

Cada item em `catalogo.fontes` aceita:

- `database_origem`
  - obrigatório
- `tabela_origem`
  - obrigatório
- `descricao_origem`
  - obrigatório
- `filtro_origem`
  - opcional

Exemplo mínimo:

```json
{
  "catalogo": {
    "group_files": "inPartition",
    "group_size_bytes": 134217728,
    "fontes": [
      {
        "database_origem": "data_base_dev",
        "tabela_origem": "tabela_contrato",
        "descricao_origem": "Tabela de Contrato",
        "filtro_origem": "data_base = '{DATA_REF}'"
      }
    ]
  },
  "csv": {
    "fontes": []
  }
}
```

### Bloco `csv`

`csv.fontes` é a lista de origens em CSV no S3.

Cada item em `csv.fontes` aceita:

- `caminho_s3_origem`
  - obrigatório
- `nome_view`
  - obrigatório
- `descricao_origem`
  - obrigatório
- `filtro_origem`
  - opcional
- `header`
  - opcional
  - padrão no código: `true`
- `delimiter`
  - opcional
  - padrão no código: `","`
- `infer_schema`
  - opcional
  - padrão no código: `true`
- `encoding`
  - opcional
  - padrão no código: `"UTF-8"`
- `quote`
  - opcional
  - padrão no código: `"\""`
- `escape`
  - opcional
  - padrão no código: `"\\"`

Exemplo mínimo:

```json
{
  "catalogo": {
    "group_files": "inPartition",
    "group_size_bytes": 134217728,
    "fontes": []
  },
  "csv": {
    "fontes": [
      {
        "caminho_s3_origem": "s3://bucket-dev-975822148093-us-east-2-an/csv/tabela_contrato.csv",
        "nome_view": "tabela_contrato_csv",
        "descricao_origem": "Tabela de Contrato CSV"
      }
    ]
  }
}
```

Exemplo completo:

```json
{
  "catalogo": {
    "group_files": "inPartition",
    "group_size_bytes": 134217728,
    "fontes": []
  },
  "csv": {
    "fontes": [
      {
        "caminho_s3_origem": "s3://bucket-dev-975822148093-us-east-2-an/csv/tabela_contrato_{ANO_MES_DATA_REF}.csv",
        "nome_view": "tabela_contrato_csv",
        "descricao_origem": "Tabela de Contrato CSV",
        "filtro_origem": "data_base = '{DATA_REF}'",
        "header": true,
        "delimiter": ",",
        "infer_schema": true,
        "encoding": "UTF-8",
        "quote": "\"",
        "escape": "\\"
      }
    ]
  }
}
```

### Como o JSON de origem é interpretado

Origem `catalogo` vira internamente:

- `database_origem` -> `database`
- `tabela_origem` -> `table`
- `descricao_origem` -> `description`
- `filtro_origem` -> `partition`
- `tipo_origem` -> `"catalogo"`

Origem `csv` vira internamente:

- `caminho_s3_origem` -> `caminho_s3`
- `nome_view` -> `table`
- `descricao_origem` -> `description`
- `filtro_origem` -> `partition`
- `tipo_origem` -> `"csv"`

## Configuração de destino

Arquivo:
- [`src/config/config_destino_dados.json`](/Users/macbookpro/Documents/git/jobglue/src/config/config_destino_dados.json)

Estrutura atual:

```json
{
  "tipo_saida_destino": "catalogo",
  "catalogo": {},
  "csv": {},
  "ambientes": {}
}
```

### Campo `tipo_saida_destino`

Valores aceitos:

- `"catalogo"`
- `"csv"`

Esse campo define qual bloco será usado como destino final.

### Bloco `catalogo`

Campos aceitos:

- `nome_database_destino`
  - obrigatório no modo `catalogo`
- `nome_tabela_destino`
  - obrigatório no modo `catalogo`
- `particao_tabela_destino`
  - obrigatório no modo `catalogo`
  - lista de colunas presentes no `DataFrame` final
- `group_files`
  - obrigatório
- `group_size_bytes`
  - obrigatório
- `use_glue_parquet_writer`
  - obrigatório
- `compression`
  - obrigatório
- `block_size_bytes`
  - obrigatório

Exemplo:

```json
{
  "tipo_saida_destino": "catalogo",
  "catalogo": {
    "nome_database_destino": "data_base_dev",
    "nome_tabela_destino": "import",
    "particao_tabela_destino": ["data_base"],
    "group_files": "inPartition",
    "group_size_bytes": 134217728,
    "use_glue_parquet_writer": true,
    "compression": "snappy",
    "block_size_bytes": 134217728
  },
  "csv": {
    "nome_pasta_destino": "import_csv",
    "nome_arquivo_csv": "import.csv",
    "incluir_cabecalho": false
  },
  "ambientes": {
    "dev": {
      "s3_destino": "s3://bucket-dev-975822148093-us-east-2-an"
    }
  }
}
```

### Bloco `csv`

Campos aceitos:

- `nome_pasta_destino`
  - obrigatório no modo `csv`
- `nome_arquivo_csv`
  - obrigatório no modo `csv`
- `incluir_cabecalho`
  - opcional
  - padrão no código: `true`

Exemplo:

```json
{
  "tipo_saida_destino": "csv",
  "catalogo": {
    "nome_database_destino": "data_base_dev",
    "nome_tabela_destino": "import",
    "particao_tabela_destino": ["data_base"],
    "group_files": "inPartition",
    "group_size_bytes": 134217728,
    "use_glue_parquet_writer": true,
    "compression": "snappy",
    "block_size_bytes": 134217728
  },
  "csv": {
    "nome_pasta_destino": "import_csv",
    "nome_arquivo_csv": "import.csv",
    "incluir_cabecalho": false
  },
  "ambientes": {
    "dev": {
      "s3_destino": "s3://bucket-dev-975822148093-us-east-2-an"
    }
  }
}
```

### Bloco `ambientes`

Campos aceitos por ambiente:

- `s3_destino`
  - obrigatório

Exemplo:

```json
"ambientes": {
  "dev": {
    "s3_destino": "s3://bucket-dev-975822148093-us-east-2-an"
  },
  "hom": {
    "s3_destino": "s3://bucket-hom-975822148093-us-east-2-an"
  },
  "prd": {
    "s3_destino": "s3://bucket-prd-975822148093-us-east-2-an"
  }
}
```

## Como a gravação funciona

### Modo `catalogo`

No modo `catalogo`, o serviço:

- valida as colunas em `particao_tabela_destino`
- monta o caminho `s3://.../<nome_tabela_destino>/`
- remove o conteúdo das partições que serão regravadas
- grava em Parquet
- atualiza o Glue Catalog com:
  - `enableUpdateCatalog=True`
  - `updateBehavior="UPDATE_IN_DATABASE"`

### Modo `csv`

No modo `csv`, o serviço:

- monta uma pasta temporária no S3
- grava CSV com `coalesce(1)`
- aplica `header` conforme `incluir_cabecalho`
- localiza o `part-*` gerado
- copia para o nome fixo configurado em `nome_arquivo_csv`
- remove os arquivos temporários

## SQL do projeto

Arquivo:
- [`src/sql/consultas.sql`](/Users/macbookpro/Documents/git/jobglue/src/sql/consultas.sql)

Regras atuais:

- consultas são separadas por `;`
- cada consulta vira uma temp view automática:
  - `query_temp_1`
  - `query_temp_2`
  - etc.
- o resultado final do arquivo é o `DataFrame` gravado no destino

Exemplo atual:

```sql
/*query_temp_1 - Leitura da tabela tabela_contrato*/
SELECT
    *
FROM
    tabela_contrato
WHERE
    vlr_cred_mes > 100;

/*query_temp_2 - Leitura da tabela tabela_contrato*/
SELECT
    num_contrato,
    vlr_cred_mes,
    data_base
FROM
    query_temp_1;
```

## Execução local com container Glue

Exemplo atual do README original:

```bash
docker run -it --rm \
    -v ~/.aws:/home/hadoop/.aws \
    -v $WORKSPACE_LOCATION:/home/hadoop/workspace/ \
    -e AWS_PROFILE=$PROFILE_NAME \
    --name glue5_pyspark \
    public.ecr.aws/glue/aws-glue-libs:5 \
    pyspark
```

## Observações importantes

- `filtro_origem` filtra linhas, não colunas
- seleção de colunas deve ser feita no SQL
- `TABLE_PREDICATES` é a fonte mais prioritária de override por tabela
- `USAR_PREDICATE_OVERRIDE_DDB=true` faz preload único no DynamoDB por `DATA_REF + JOB_NAME`
- o override do DynamoDB só é usado quando a tabela não tiver valor em `TABLE_PREDICATES`
- `DBLOCAL=true` só muda a `database` de leitura no modo `catalogo` e fora de `prd`
- o serviço hoje trabalha com um único destino final por execução, definido por `tipo_saida_destino`

## Paridade com o código

Esta documentação foi atualizada com base no comportamento atual de:

- [`src/main.py`](/Users/macbookpro/Documents/git/jobglue/src/main.py)
- [`src/utils/config_origem_dados.py`](/Users/macbookpro/Documents/git/jobglue/src/utils/config_origem_dados.py)
- [`src/utils/config_destino_dados.py`](/Users/macbookpro/Documents/git/jobglue/src/utils/config_destino_dados.py)
- [`src/utils/gravar_catalogo_glue.py`](/Users/macbookpro/Documents/git/jobglue/src/utils/gravar_catalogo_glue.py)
