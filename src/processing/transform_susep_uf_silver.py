import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_FILE = "data/bronze/susep_uf.parquet"
BRONZE_RAMOS = "data/bronze/susep_ramos.parquet"
SILVER_FILE = "data/silver/susep_uf.parquet"
LOG_FILE = "logs/processing.log"

# Colunas monetarias que vieram como texto com virgula decimal (formato BR)
COLUNAS_MONETARIAS = [
    "premio_dir", "premio_ret", "sin_dir", "prem_ret_liq", "salvados", "recuperacao",
]
CHAVE = ["coenti", "damesano", "ramos", "uf"]
UFS_VALIDAS = [
    "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA",
    "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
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
logger = logging.getLogger("transform_susep_uf_silver")


def extract(spark):
    logger.info("Lendo camada Bronze: %s", BRONZE_FILE)

    if not Path(BRONZE_FILE).exists():
        logger.error("Arquivo Bronze não encontrado: %s", BRONZE_FILE)
        raise FileNotFoundError(f"Arquivo não encontrado: {BRONZE_FILE}")

    df = spark.read.parquet(BRONZE_FILE)
    total_bronze = df.count()
    logger.info("Registros lidos da Bronze: %s", f"{total_bronze:,}")
    return df, total_bronze


def padronizar_textos(df):
    logger.info("Padronizando textos: UF em maiúsculas (coluna uf), ramos e gracodigo sem espaços")
    df = (
        df.withColumnRenamed("UF", "uf")
        .withColumn("uf", F.upper(F.trim(F.col("uf"))))
        .withColumn("ramos", F.trim(F.col("ramos")))
        .withColumn("gracodigo", F.trim(F.col("gracodigo")))
    )
    return df


def converter_tipos_chave(df):
    logger.info("Convertendo chaves: coenti/damesano para bigint; criando ano e coramo")
    df = (
        df.withColumn("coenti", F.col("coenti").cast("bigint"))
        .withColumn("damesano", F.col("damesano").cast("bigint"))
        .withColumn("ano", (F.col("damesano") / 100).cast("int"))
        .withColumn("coramo", F.col("ramos").cast("bigint"))
    )
    return df


def converter_colunas_monetarias(df):
    logger.info("Convertendo %s colunas de texto (virgula BR) para double", len(COLUNAS_MONETARIAS))

    def texto(c):
        return F.regexp_replace(F.trim(F.col(c)), ",", ".")

    metricas = []
    for c in COLUNAS_MONETARIAS:
        metricas.append(
            F.count(F.when((F.trim(F.col(c)) != "") & texto(c).try_cast("double").isNull(), 1)).alias(f"{c}__falha")
        )
        metricas.append(F.count(F.when(F.trim(F.col(c)) == "", 1)).alias(f"{c}__vazio"))
    resultado = df.select(metricas).collect()[0].asDict()

    falhas = {k.replace("__falha", ""): v for k, v in resultado.items() if k.endswith("__falha") and v > 0}
    vazios = {k.replace("__vazio", ""): v for k, v in resultado.items() if k.endswith("__vazio") and v > 0}

    if falhas:
        logger.error("Valores que não puderam ser convertidos para número: %s", falhas)
        raise ValueError(f"Falha de conversão monetária: {falhas}")

    for c in COLUNAS_MONETARIAS:
        df = df.withColumn(c, texto(c).try_cast("double"))

    if vazios:
        logger.warning("Valores vazios encontrados (serão preenchidos com 0.0): %s", vazios)
        df = df.fillna(0.0, subset=COLUNAS_MONETARIAS)
    else:
        logger.info("Nenhum valor vazio nas colunas monetárias.")

    logger.info("Conversão concluída.")
    return df


def verificar_chave_unica(df):
    logger.info("Verificando unicidade da chave %s ...", CHAVE)
    total = df.count()
    distintos = df.select(CHAVE).distinct().count()

    if total != distintos:
        logger.error("Chave duplicada! Linhas: %s | Chaves distintas: %s", f"{total:,}", f"{distintos:,}")
        raise ValueError("A chave (coenti, damesano, ramos, uf) não é única.")

    logger.info("Chave única confirmada: %s registros.", f"{total:,}")
    return total


def load(df):
    logger.info("Salvando camada Silver particionada por ano em: %s", SILVER_FILE)

    try:
        Path("data/silver").mkdir(parents=True, exist_ok=True)
        df.repartition("ano").write.mode("overwrite").partitionBy("ano").parquet(SILVER_FILE)
    except Exception:
        logger.exception("Falha ao salvar a camada Silver: %s", SILVER_FILE)
        raise

    logger.info("Arquivo salvo com sucesso: %s", SILVER_FILE)


def validar_saida(spark, total_bronze):
    logger.info("Validando a Silver gravada (releitura do disco)...")
    silver = spark.read.parquet(SILVER_FILE)
    ramos = spark.read.parquet(BRONZE_RAMOS).select(F.col("coramo").cast("bigint").alias("rc")).distinct()

    total = silver.count()
    chaves_nulas = silver.filter(
        F.col("coenti").isNull() | F.col("damesano").isNull()
        | F.col("coramo").isNull() | F.col("uf").isNull()
    ).count()
    ufs_invalidas = silver.filter(~F.col("uf").isin(UFS_VALIDAS)).count()
    ramos_orfaos = (
        silver.select("coramo").distinct()
        .join(ramos, F.col("coramo") == F.col("rc"), "left_anti")
        .count()
    )
    faixa = silver.agg(F.min("ano").alias("ano_min"), F.max("ano").alias("ano_max")).collect()[0]

    logger.info(
        "Silver: registros=%s | chaves nulas=%s | UFs inválidas=%s | ramos sem dimensão=%s | anos=%s a %s",
        f"{total:,}", chaves_nulas, ufs_invalidas, ramos_orfaos, faixa["ano_min"], faixa["ano_max"],
    )

    if total != total_bronze:
        raise ValueError(f"Contagem divergente: Bronze={total_bronze} | Silver={total}")
    if chaves_nulas or ufs_invalidas or ramos_orfaos:
        raise ValueError("Validação da Silver falhou. Consulte o log.")

    logger.info("Validação OK.")


def main():
    logger.info("===== Início da execução: transform_susep_uf_silver =====")

    spark = (
        SparkSession.builder.appName("transform_susep_uf_silver")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df, total_bronze = extract(spark)
        df = padronizar_textos(df)
        df = converter_tipos_chave(df)
        df = converter_colunas_monetarias(df)
        verificar_chave_unica(df)

        load(df)
        validar_saida(spark, total_bronze)
        logger.info("Pipeline Silver concluído com sucesso!")
    except Exception:
        logger.error("Pipeline finalizado com erro. Consulte os detalhes acima.")
        raise
    finally:
        spark.stop()
        logger.info("===== Fim da execução: transform_susep_uf_silver =====\n")


if __name__ == "__main__":
    main()