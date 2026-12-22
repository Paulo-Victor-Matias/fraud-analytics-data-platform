import logging
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SILVER_FRAUDE = "data/silver/fraud_transactions.parquet"
GOLD_DIR = "data/gold"
LOG_FILE = "logs/processing.log"
COLUNAS_V = [f"V{i}" for i in range(1, 29)]

Path("logs").mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("build_gold_fraude")


def ler(spark, caminho):
    if not Path(caminho).exists():
        logger.error("Arquivo não encontrado: %s", caminho)
        raise FileNotFoundError(f"Arquivo não encontrado: {caminho}")
    return spark.read.parquet(caminho)


def construir_dim_janela_hora(spark, fraude):
    faixa = fraude.agg(
        F.floor(F.min("Time") / 3600).alias("minimo"),
        F.floor(F.max("Time") / 3600).alias("maximo"),
    ).collect()[0]
    minimo, maximo = int(faixa["minimo"]), int(faixa["maximo"])
    logger.info(
        "dim_janela_hora: horas %s a %s desde o início da captura "
        "(Time é segundos desde a 1ª transação, não horário do relógio)", minimo, maximo,
    )
    linhas = [(h, h // 24 + 1, h % 24) for h in range(minimo, maximo + 1)]
    return spark.createDataFrame(linhas, "sk_hora int, dia_relativo int, hora_no_dia_relativo int")


def construir_fato(fraude):
    logger.info("Construindo fato_transacoes_fraude (grão: uma transação)")
    janela = Window.orderBy("Time", "Amount", "V1", "V2")
    return (
        fraude.withColumn("sk_transacao", F.row_number().over(janela).cast("bigint"))
        .withColumn("sk_hora", F.floor(F.col("Time") / 3600).cast("int"))
        .select(
            "sk_transacao",
            "sk_hora",
            F.col("Time").alias("tempo_segundos"),
            F.col("Amount").alias("valor"),
            F.col("Class").cast("int").alias("classe"),
            (F.col("Class") == 1).alias("is_fraude"),
            *COLUNAS_V,
        )
    )


def load(df, nome):
    caminho = f"{GOLD_DIR}/{nome}.parquet"
    logger.info("Salvando camada Gold em: %s", caminho)
    try:
        Path(GOLD_DIR).mkdir(parents=True, exist_ok=True)
        df.coalesce(1).write.mode("overwrite").parquet(caminho)
    except Exception:
        logger.exception("Falha ao salvar a camada Gold: %s", caminho)
        raise
    logger.info("Arquivo salvo com sucesso: %s", caminho)
    return caminho


def validar(spark, caminho_fato, caminho_dim, fraude):
    logger.info("Validando o modelo da fraude (releitura do disco)...")
    fato = spark.read.parquet(caminho_fato)
    dim = spark.read.parquet(caminho_dim)

    total = fato.count()
    total_silver = fraude.count()
    distintos = fato.select("sk_transacao").distinct().count()
    nulos = fato.filter(F.col("sk_transacao").isNull() | F.col("sk_hora").isNull()).count()
    orfaos = (
        fato.select("sk_hora").distinct()
        .join(dim.select(F.col("sk_hora").alias("_d")), F.col("sk_hora") == F.col("_d"), "left_anti")
        .count()
    )
    fraudes = fato.filter("is_fraude").count()
    soma_fato = fato.agg(F.sum("valor")).first()[0]
    soma_silver = fraude.agg(F.sum("Amount")).first()[0]

    logger.info(
        "fato_transacoes_fraude: registros=%s | chaves distintas=%s | chaves nulas=%s | horas sem dimensão=%s",
        f"{total:,}", f"{distintos:,}", nulos, orfaos,
    )
    logger.info("Fraudes: %s (%.4f%%) | soma valor Gold=%.2f | Silver=%.2f",
                f"{fraudes:,}", fraudes / total * 100, soma_fato, soma_silver)

    if total != total_silver:
        raise ValueError(f"Contagem divergente. Silver={total_silver} | Gold={total}")
    if distintos != total or nulos or orfaos:
        raise ValueError("Validação da fato de fraude falhou. Consulte o log.")
    if abs(soma_fato - soma_silver) > max(1.0, abs(soma_silver) * 1e-9):
        raise ValueError("Soma de valores diverge entre Silver e Gold.")

    logger.info("Validação OK.")


def main():
    logger.info("===== Início da execução: build_gold_fraude =====")

    spark = (
        SparkSession.builder.appName("build_gold_fraude")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        fraude = ler(spark, SILVER_FRAUDE)
        caminho_dim = load(construir_dim_janela_hora(spark, fraude), "dim_janela_hora")
        caminho_fato = load(construir_fato(fraude), "fato_transacoes_fraude")
        validar(spark, caminho_fato, caminho_dim, fraude)
        logger.info("Modelo Gold da fraude concluído com sucesso!")
    except Exception:
        logger.error("Pipeline finalizado com erro. Consulte os detalhes acima.")
        raise
    finally:
        spark.stop()
        logger.info("===== Fim da execução: build_gold_fraude =====\n")


if __name__ == "__main__":
    main()