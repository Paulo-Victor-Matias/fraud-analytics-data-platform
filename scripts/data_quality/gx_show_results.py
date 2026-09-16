import great_expectations as gx
from dotenv import load_dotenv

load_dotenv()

context = gx.get_context(mode="file", project_root_dir="great_expectations")
checkpoint = context.checkpoints.get("susep_bronze_checkpoint")

result = checkpoint.run()

for validation_result in result.run_results.values():
    for r in validation_result.results:
        status = "OK " if r.success else "FALHOU"
        expectation_type = r.expectation_config.type
        kwargs = r.expectation_config.kwargs
        print(f"[{status}] {expectation_type} -> {kwargs}")
        if not r.success:
            # Mostra detalhes do que falhou (contagem, exemplos)
            print("   detalhes:", r.result)
