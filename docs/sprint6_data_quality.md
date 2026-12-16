# Sprint 6 - Data Quality (Great Expectations)

## Objetivo
Garantir a confiabilidade dos dados na camada Bronze antes de seguirem para Silver/Gold, usando Great Expectations (GX Core 1.23.0) como ferramenta de validação declarativa.

## Dataset validado: bronze.susep_seguros
Fonte: PostgreSQL, schema `bronze`, tabela `susep_seguros` (1.784.838 registros).

## Expectation Suite: susep_bronze_suite

| Categoria          | Expectation                                              | Coluna(s)                          | Resultado |
|---------------------|-----------------------------------------------------------|--------------------------------------|-----------|
| Coluna obrigatória   | expect_column_values_to_not_be_null                       | damesano                             | OK        |
| Coluna obrigatória   | expect_column_values_to_not_be_null                       | coenti                               | OK        |
| Coluna obrigatória   | expect_column_values_to_not_be_null                       | cogrupo                              | OK        |
| Coluna obrigatória   | expect_column_values_to_not_be_null                       | coramo                               | **FALHOU** (2 nulos / 1.784.838 — 0,00011%) |
| Tipo                 | expect_column_values_to_be_in_type_list                   | damesano                             | OK        |
| Tipo                 | expect_column_values_to_be_in_type_list                   | coenti                               | OK        |
| Intervalo válido     | expect_column_values_to_be_between (199501–202612)         | damesano                             | OK        |
| Duplicidade          | expect_compound_columns_to_be_unique                       | damesano, coenti, cogrupo, coramo    | OK        |

## Achados

### 1. Nulos em `coramo` (2 registros) — investigado
Linhas: `(damesano=199503, coenti=5321, cogrupo=99999)` e `(damesano=199504, coenti=5321, cogrupo=99999)`.

Análise: ambas têm `cogrupo = 99999` (valor sentinela, aparentando "grupo não aplicável/não informado") e **todas as colunas monetárias são zero**. Ocorrem nos meses iniciais da série histórica (mar/abr de 1995), mesma seguradora, sem nenhuma atividade financeira registrada — indício de linhas de placeholder/"sem operação" geradas pelo sistema de origem, não erros de carga.

**Status: RESOLVIDO — confirmado via cross-check com o pipeline Silver.**

O script `src/processing/transform_susep_seguros_silver.py` já trata esse caso na função `remover_coramo_nulo()`, filtrando `coramo IS NOT NULL` antes de salvar a Silver. Confirmação cruzada no `logs/processing.log`:

    2026-09-01 07:11:26 | INFO | Verificando registros com coramo nulo (chave de JOIN com susep_ramos)...
    2026-09-01 07:11:27 | WARNING | Registros removidos por coramo nulo (sem chave para JOIN com ramos): 2

Os 2 registros identificados pelo Great Expectations na Bronze batem exatamente com os 2 registros já removidos pelo pipeline Silver — validação cruzada entre as duas camadas confirmando consistência do tratamento. Nenhuma ação adicional necessária.

### 2. Confirmação da granularidade da tabela
A combinação `damesano + coenti + cogrupo + coramo` é única em toda a base — confirma que essa é a chave natural/grão da tabela `susep_seguros` (uma linha por seguradora, grupo, ramo e período). Validação formal de algo que vinha sendo assumido desde a Sprint 4.

## Ferramental
- Great Expectations 1.23.0 (GX Core, API `data_sources` / `suites` / `ValidationDefinition` / `Checkpoint`)
- Conexão via SQLAlchemy sobre PostgreSQL (schema `bronze`)
- Data Docs gerados em `great_expectations/uncommitted/data_docs/local_site/index.html`

## Investigação dos nulos em `coramo` (16/12/2026)

- Consulta: `SELECT * FROM bronze.susep_seguros WHERE coramo IS NULL;`
- Resultado: 2 linhas (entidade 5321, grupo 99999, períodos 199503 e 199504).
- Todas as colunas de valores (prêmios, sinistros, despesas) estão zeradas.
- Conclusão: registros vazios, sem informação financeira. A remoção na Silver (Sprint 5) foi segura.
- Validação cruzada: Bronze 1.784.838 linhas, Silver 1.784.836 linhas (diferença = 2).
