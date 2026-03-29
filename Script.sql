CREATE EXTERNAL TABLE `tabela_contrato` (
  `num_contrato` string COMMENT '',
  `produto` string COMMENT '',
  `vlr_cred_mes` double COMMENT ''
) PARTITIONED BY (`data_base` string COMMENT '') ROW FORMAT SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' STORED AS INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat' LOCATION 's3://bucket-dev-975822148093-us-east-2-an/tabela_contrato/' TBLPROPERTIES (
  'classification' = 'parquet',
  'last_modified_by' = 'hadoop',
  'last_modified_time' = '1774783428',
  'transient_lastDdlTime' = '1774783428'
)
INSERT INTO
  data_base_dev.tabela_contrato (num_contrato, produto, vlr_cred_mes, data_base)
VALUES
  ('1', 'produto_a', 100.0, '202501'),
  ('2', 'produto_b', 200.0, '202501'),
  ('3', 'produto_c', 300.0, '202501'),
  ('4', 'produto_d', 400.0, '202501'),
  ('5', 'produto_e', 500.0, '202501'),
  ('6', 'produto_f', 600.0, '202501'),
  ('7', 'produto_g', 700.0, '202501'),
  ('8', 'produto_h', 800.0, '202501'),
  ('9', 'produto_i', 900.0, '202501'),
  ('10', 'produto_j', 1000.0, '202501');

INSERT INTO
  data_base_dev.tabela_contrato (num_contrato, produto, vlr_cred_mes, data_base)
VALUES
  ('1', 'produto_a', 100.0, '202502'),
  ('2', 'produto_b', 200.0, '202502'),
  ('3', 'produto_c', 300.0, '202502'),
  ('4', 'produto_d', 400.0, '202502'),
  ('5', 'produto_e', 500.0, '202502'),
  ('6', 'produto_f', 600.0, '202502'),
  ('7', 'produto_g', 700.0, '202502'),
  ('8', 'produto_h', 800.0, '202502'),
  ('9', 'produto_i', 900.0, '202502'),
  ('10', 'produto_j', 1000.0, '202502');

Dynamodb Item:

  {
  "pk": {
    "S": "202502"
  },
  "sk": {
    "S": "JOBGLUE-EXEMPLO#tabela_contrato"
  },
  "enabled": {
    "BOOL": true
  },
  "predicate": {
    "S": "data_base = '202502'"
  },
  "job_name": {
    "S": "JOBGLUE-EXEMPLO"
  },
  "table_name": {
    "S": "tabela_contrato"
  },
  "data_ref": {
    "S": "202502"
  }
}