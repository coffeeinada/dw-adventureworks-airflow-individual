# dw-adventureworks-airflow-individual
trabalho individual

# Data Warehouse AdventureWorks (Compras) — Star Schema & ETL Incremental com Apache Airflow

Projeto individual desenvolvido para a disciplina de Engenharia de Dados / Business Intelligence (Unisales), contemplando a modelagem multidimensional no padrão **Star Schema**, implementação física em **PostgreSQL**, orquestração de pipeline **ETL incremental** via **Apache Airflow** e consultas analíticas para **10 indicadores de desempenho (KPIs)**.

**Autora:** Debora Cupertino De Araújo Lacerda

---

## Estrutura do Repositório

```text
├── dags/
│   └── etl_adventureworks_dw.py     # DAG do Apache Airflow (ETL Incremental)
├── database/
│   ├── 01_ddl_dw.sql                # Criação do schema dw, dimensões, fato e tabela de watermark
│   └── 02_queries_kpis.sql          # Consultas SQL dos 10 KPIs analíticos
├── requirements.txt                 # Dependências Python do pipeline
└── README.md                        # Documentação técnica do projeto
