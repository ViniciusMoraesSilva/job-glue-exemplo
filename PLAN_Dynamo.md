# Centralizar overrides de predicate fora da Step Function

## Resumo
Hoje o override extraordinário de `push_down_predicate` depende de `TablePredicates` no argumento do job, o que força a Step Function a carregar esse payload para cada Glue Job. Para evitar isso, a arquitetura recomendada é mover os overrides para uma tabela DynamoDB central, consultada pelos jobs em runtime.

O override será aplicado por `execucao/data_ref`, para limitar o efeito ao contexto extraordinário e evitar vazamento para execuções futuras.

## Mudanças de arquitetura
- Criar uma tabela DynamoDB para overrides de leitura, por exemplo `glue_predicate_overrides`.
- Modelar cada item com chaves que permitam lookup previsível por execução extraordinária, com algo como:
  - `pk`: identificador da execução extraordinária ou `data_ref`
  - `sk`: combinação `job_name#table_name`
- Campos do item:
  - `predicate`
  - `enabled`
  - `job_name`
  - `table_name`
  - `data_ref`
  - opcionalmente `created_at`, `created_by`, `motivo`, `expires_at`
- Ajustar o job Glue para resolver o predicate nesta ordem:
  1. override em DynamoDB para `job + tabela + execucao/data_ref`
  2. `TablePredicates` por argumento, se ainda quiser compatibilidade temporária
  3. predicate padrão do código
- Manter a Step Function enxuta:
  - passar apenas um identificador curto do contexto extraordinário, idealmente `EXECUTION_ID` ou reaproveitar `DATA_REF` se isso já diferenciar corretamente a execução
  - não repetir predicates completos para cada job
- Cada job consulta DynamoDB somente quando estiver em execução extraordinária, ou sempre, mas de forma leve e determinística.

## Mudanças no código
- Em [`src/main.py`](/Users/macbookpro/Documents/git/jobglue/src/main.py), extrair a lógica de resolução de predicate para um método dedicado, em vez de depender só de `self.predicates`.
- Adicionar uma camada utilitária para consulta ao DynamoDB, por exemplo em `utils`, responsável por:
  - buscar override por `job_name`, `table_name` e identificador de execução
  - retornar `None` quando não houver override ativo
- Atualizar `carregar_dados_glue(...)` para usar esse resolvedor antes de aplicar `push_down_predicate`.
- Manter `resolver_argumento_predicates()` apenas como fallback de transição, se desejar migração gradual.

## Testes e cenários
- Validar execução normal sem item no DynamoDB: deve usar o predicate padrão do código.
- Validar execução extraordinária com item na tabela: deve sobrescrever apenas a tabela alvo.
- Validar múltiplos jobs na mesma Step Function usando o mesmo identificador de execução, cada um buscando seu próprio override.
- Validar ausência de override para uma tabela específica sem quebrar as demais.
- Validar comportamento quando houver item desabilitado ou com chave incorreta.
- Validar que o payload da Step Function não cresce com a quantidade de jobs/tabelas.

## Assumptions
- DynamoDB será a fonte central dos overrides extraordinários.
- O override deve valer por execução ou `data_ref`, não como configuração permanente.
- A Step Function continuará passando apenas contexto mínimo, não os predicates completos.
- Como não há infra de Step Function no repositório atual, o desenho acima assume que a orquestração pode adicionar um identificador curto comum a todos os jobs da execução extraordinária.
