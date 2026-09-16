path = "docs/sprint6_data_quality.md"

with open(path, "r", encoding="utf-8") as f:
    lines = f.readlines()

TARGET_LINE = 29  # linha confirmada via grep -n

novo_texto = """**Status: RESOLVIDO — confirmado via cross-check com o pipeline Silver.**

O script `src/processing/transform_susep_seguros_silver.py` já trata esse caso na função `remover_coramo_nulo()`, filtrando `coramo IS NOT NULL` antes de salvar a Silver. Confirmação cruzada no `logs/processing.log`:

    2026-09-01 07:11:26 | INFO | Verificando registros com coramo nulo (chave de JOIN com susep_ramos)...
    2026-09-01 07:11:27 | WARNING | Registros removidos por coramo nulo (sem chave para JOIN com ramos): 2

Os 2 registros identificados pelo Great Expectations na Bronze batem exatamente com os 2 registros já removidos pelo pipeline Silver — validação cruzada entre as duas camadas confirmando consistência do tratamento. Nenhuma ação adicional necessária.
"""

idx = TARGET_LINE - 1  # lista é 0-indexed
lines[idx] = novo_texto

with open(path, "w", encoding="utf-8") as f:
    f.writelines(lines)

print("OK: linha", TARGET_LINE, "substituida com sucesso.")
