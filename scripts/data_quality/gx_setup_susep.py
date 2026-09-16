import great_expectations as gx
from dotenv import load_dotenv

load_dotenv()  # carrega .env para o ambiente, permitindo a substituição ${VAR} do GX

context = gx.get_context(mode="file", project_root_dir="great_expectations")

data_source = context.data_sources.add_postgres(
    name="postgres_bronze",
    connection_string=(
        "postgresql+psycopg2://${DB_USER}:${DB_PASSWORD}"
        "@${DB_HOST}:${DB_PORT}/${DB_NAME}"
    ),
)

table_asset = data_source.add_table_asset(
    table_name="susep_seguros",
    name="susep_bronze_asset",
    schema_name="bronze",
)

batch_definition = table_asset.add_batch_definition_whole_table(name="FULL_TABLE")

batch = batch_definition.get_batch()
print(batch.head())
