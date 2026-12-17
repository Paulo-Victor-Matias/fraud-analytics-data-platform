import logging
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

RAW_FILE = "data/raw/susep/base_completa/SES_UF2.csv"
BRONZE_DIR = "data/bronze"
BRONZE_FILE = f"{BRONZE_DIR}/susep_uf.parquet"
LOG_FILE = "logs/ingestion.log"
CHUNK_SIZE = 500_000
COLUNAS_ESPERADAS = [
    "coenti", "damesano", "ramos", "UF", "premio_dir", "premio_ret",
    "sin_dir", "prem_ret_liq", "gracodigo", "salvados", "recuperacao",
]

Path("logs").mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("ingest_susep_uf")


def contar_linhas_fonte(caminho):
    """Conta as linhas do arquivo original (sem o cabeçalho), de forma independente do pandas."""
    total = 0
    with open(caminho, "rb") as f:
        while bloco := f.read(1024 * 1024 * 16):
            total += bloco.count(b"\n")
    return total - 1


def extract():
    logger.info("Iniciando extração de: %s", RAW_FILE)

    if not Path(RAW_FILE).exists():
        logger.error("Arquivo de entrada não encontrado: %s", RAW_FILE)
        raise FileNotFoundError(f"Arquivo não encontrado: {RAW_FILE}")

    try:
        leitor = pd.read_csv(
            RAW_FILE,
            sep=";",
            encoding="latin-1",
            dtype=str,
            keep_default_na=False,
            chunksize=CHUNK_SIZE,
        )
        for i, bloco in enumerate(leitor, start=1):
            if i == 1 and list(bloco.columns) != COLUNAS_ESPERADAS:
                logger.error("Colunas inesperadas: %s", list(bloco.columns))
                raise ValueError("Cabeçalho do arquivo difere do esperado.")
            yield bloco
    except Exception:
        logger.exception("Falha ao ler o arquivo: %s", RAW_FILE)
        raise


def transform(bloco):
    # Camada Bronze: nenhuma regra aplicada, tudo permanece como texto
    return bloco


def load(blocos):
    Path(BRONZE_DIR).mkdir(parents=True, exist_ok=True)
    temporario = f"{BRONZE_FILE}.tmp"
    writer = None
    total = 0

    try:
        for i, bloco in enumerate(blocos, start=1):
            tabela = pa.Table.from_pandas(transform(bloco), preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(temporario, tabela.schema)
            writer.write_table(tabela)
            total += len(bloco)
            logger.info("Bloco %s gravado. Acumulado: %s registros", i, f"{total:,}")
    except Exception:
        logger.exception("Falha ao gravar o Parquet: %s", BRONZE_FILE)
        if writer is not None:
            writer.close()
        Path(temporario).unlink(missing_ok=True)
        raise

    if writer is None or total == 0:
        logger.error("Arquivo lido, mas contém 0 registros: %s", RAW_FILE)
        raise ValueError(f"Nenhum registro encontrado em {RAW_FILE}")

    writer.close()
    Path(temporario).replace(BRONZE_FILE)
    logger.info("Arquivo salvo com sucesso: %s", BRONZE_FILE)
    return total


def validate(total_extraido):
    linhas_fonte = contar_linhas_fonte(RAW_FILE)
    registros_salvos = pq.ParquetFile(BRONZE_FILE).metadata.num_rows

    if not (total_extraido == registros_salvos == linhas_fonte):
        logger.error(
            "Divergência na validação! Fonte: %s | Extraídos: %s | Salvos: %s",
            linhas_fonte, total_extraido, registros_salvos,
        )
        raise ValueError("Contagens de registros não batem.")

    logger.info("Validação OK: %s registros conferidos.", f"{registros_salvos:,}")


def main():
    logger.info("===== Início da execução: ingest_susep_uf =====")
    try:
        total = load(extract())
        validate(total)
        logger.info("Pipeline concluído com sucesso! Registros: %s", f"{total:,}")
    except Exception:
        logger.error("Pipeline finalizado com erro. Consulte os detalhes acima.")
        raise
    finally:
        logger.info("===== Fim da execução: ingest_susep_uf =====\n")


if __name__ == "__main__":
    main()
