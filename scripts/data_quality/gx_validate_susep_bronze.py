import great_expectations as gx
from dotenv import load_dotenv

load_dotenv()

context = gx.get_context(mode="file", project_root_dir="great_expectations")

# --- Reconectar no Data Source já criado ---
data_source = context.data_sources.get("postgres_bronze")
table_asset = data_source.get_asset("susep_bronze_asset")
batch_definition = table_asset.get_batch_definition("FULL_TABLE")

# --- Criar a Expectation Suite ---
suite_name = "susep_bronze_suite"
suite = gx.ExpectationSuite(name=suite_name)
suite = context.suites.add(suite)

# 1. Colunas obrigatórias (não podem ser nulas)
for col in ["damesano", "coenti", "cogrupo", "coramo"]:
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=col))

# 2. Tipos esperados
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeInTypeList(
        column="damesano", type_list=["INTEGER", "BIGINT", "NUMERIC"]
    )
)
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeInTypeList(
        column="coenti", type_list=["INTEGER", "BIGINT", "NUMERIC"]
    )
)

# 3. Duplicidade: chave candidata (período + seguradora + grupo + ramo)
suite.add_expectation(
    gx.expectations.ExpectCompoundColumnsToBeUnique(
        column_list=["damesano", "coenti", "cogrupo", "coramo"]
    )
)

# 4. Intervalos válidos
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="damesano", min_value=199501, max_value=202612
    )
)

# --- Criar a Validation Definition ---
validation_definition = gx.ValidationDefinition(
    data=batch_definition, suite=suite, name="susep_bronze_validation"
)
validation_definition = context.validation_definitions.add(validation_definition)

# --- Criar e rodar o Checkpoint ---
checkpoint = gx.Checkpoint(
    name="susep_bronze_checkpoint",
    validation_definitions=[validation_definition],
    actions=[gx.checkpoint.UpdateDataDocsAction(name="update_data_docs")],
)
checkpoint = context.checkpoints.add(checkpoint)

result = checkpoint.run()

print("Sucesso geral:", result.success)
context.build_data_docs()
print("Data Docs gerados em: great_expectations/uncommitted/data_docs/local_site/index.html")
