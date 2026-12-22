# Fraud Analytics Data Platform

Plataforma de dados do mercado de seguros brasileiro, construída com **dados abertos da SUSEP** e uma base pública de fraude em cartão de crédito. O objetivo é levar os arquivos brutos até tabelas confiáveis para analisar sinistralidade e estudar fraude.

> 🚧 **Em desenvolvimento.** As camadas Bronze e Silver, a carga no PostgreSQL, as análises em SQL e a validação de qualidade estão prontas. A camada Gold está em modelagem. Airflow, dashboard e nuvem ainda não foram implementados.

## Dados

| Fonte | Registros | Período |
|---|---|---|
| SUSEP: prêmios e sinistros por seguradora e ramo (`Ses_seguros`) | 1.784.838 | 1995 a 2026 |
| SUSEP: prêmios e sinistros por UF (`SES_UF2`) | 9.746.598 | 2003 a 2026 |
| Credit Card Fraud Detection (`creditcard.csv`) | 284.807 | cerca de 48 horas |

Os arquivos brutos não ficam no repositório por causa do tamanho.

## Fluxo

```mermaid
flowchart LR
    A[CSV SUSEP<br/>e fraude] -->|Python, pandas| B[(Bronze<br/>Parquet)]
    B -->|PySpark| C[(Silver<br/>Parquet)]
    B --> D[(PostgreSQL<br/>em Docker)]
    D --> E[Análises SQL]
    D --> F[Great Expectations]
    C -.->|em modelagem| G[(Gold)]
```

## Situação de cada etapa

| Etapa | Situação |
|---|---|
| Ingestão para Bronze, com logs e conferência de contagem | ✅ Pronto |
| Bronze para Silver com PySpark | ✅ Pronto |
| Carga da Bronze no PostgreSQL | ✅ Pronto |
| Análises de sinistralidade em SQL (CTE, window functions, view) | ✅ Pronto |
| Validação de qualidade com Great Expectations (`susep_seguros`) | ✅ Pronto |
| Modelagem dimensional (Gold) | 🚧 Em andamento |
| Orquestração com Airflow | 📋 Planejado |
| Dashboard | 📋 Planejado |
| Testes automatizados | 📋 Planejado |
| Execução em nuvem (AWS) | 📋 Planejado |

## O que os dados mostraram

- **1.081 transações duplicadas** na base de fraude, removidas na Silver.
- **2 registros sem código de ramo** na base da SUSEP. O Great Expectations apontou o problema na Bronze, e a contagem bateu com o que o pipeline remove na Silver.
- **Mudança de layout em dezembro de 2013:** o sinistro passa a ser informado em outra coluna. Por isso, a view de sinistralidade anual só deve ser usada a partir de 2014.

## Tecnologias

Python · pandas · PySpark · SQL · PostgreSQL · Docker · Great Expectations · Parquet

## Estrutura

```text
src/ingestion/          ingestão para Bronze e carga no PostgreSQL
src/processing/         transformações Bronze para Silver (PySpark)
scripts/sql/            análises de sinistralidade
scripts/data_quality/   validações com Great Expectations
docs/                   arquitetura e decisões de cada sprint
```

## Documentação

- [Entendimento dos dados](docs/sprint1_data_understanding.md)
- [Transformações da Silver](docs/sprint5_silver_transformations.md)
- [Qualidade de dados](docs/sprint6_data_quality.md)
- [Modelagem da Gold](docs/sprint7_modelagem_gold.md)

---
Feito por **Paulo Victor Matias Ferreira** · [LinkedIn](https://www.linkedin.com/in/pv-matias-ferreira) · [GitHub](https://github.com/Paulo-Victor-Matias)
