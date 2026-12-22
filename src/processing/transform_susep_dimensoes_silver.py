import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_CIAS = "data/bronze/susep_cias.parquet"
BRONZE_RAMOS = "data/bronze/susep_ramos.parquet"
SILVER_CIAS = "data/silver/susep_cias.parquet"
SILVER_RAMOS = "data/silver/susep_ramos.parquet"
SILVER_SEGUROS = "data/silver/susep_seguros.parquet"
SILVER_UF = "data/silver/susep_uf.parquet"
LOG_FILE = "logs/processing.log"

Path("logs").mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("transform_susep_dimensoes_silver")


def extract(spark, caminho):
    logger.info("Lendo camada Bronze: %s", caminho)

    if not Path(caminho).exists():
        logger.error("Arquivo Bronze não encontrado: %s", caminho)
        raise FileNotFoundError(f"Arquivo não encontrado: {caminho}")

    df = spark.read.parquet(caminho)
    logger.info("Registros lidos: %s", f"{df.count():,}")
    return df


def transformar_cias(df):
    logger.info("Transformando susep_cias: tipos, trim e descarte de colunas de grupo vazias")

    com_conteudo = df.filter(
        (F.trim(F.col("Cogrupo").cast("string")) != "") | F.col("Nogrupo").isNotNull()
    ).count()
    if com_conteudo > 0:
        logger.error("Cogrupo/Nogrupo têm %s linhas com conteúdo; não é seguro descartar.", com_conteudo)
        raise ValueError("Colunas de grupo não estão vazias.")
    logger.info("Cogrupo e Nogrupo vazias em todas as linhas: descartadas.")

    return df.select(
        F.col("Coenti").cast("bigint").alias("coenti"),
        F.trim(F.col("Noenti")).alias("noenti"),
    )


def transformar_ramos(df):
    logger.info("Transformando susep_ramos: separando código e nome em noramo")

    padrao = r"^\s*(\d+)\s*-\s*"
    df = df.select(
        F.col("coramo").cast("bigint").alias("coramo"),
        F.trim(F.regexp_replace(F.col("noramo"), padrao, "")).alias("noramo"),
        F.regexp_extract(F.col("noramo"), padrao, 1).try_cast("bigint").alias("_codigo_texto"),
    )

    divergentes = df.filter(
        F.col("_codigo_texto").isNotNull() & (F.col("_codigo_texto") != F.col("coramo"))
    ).count()
    if divergentes > 0:
        logger.warning("Ramos em que o código do texto difere de coramo: %s", divergentes)
    else:
        logger.info("Código do texto confere com coramo em todos os ramos.")

    return df.drop("_codigo_texto")


def verificar_chave(df, chave, nome):
    total = df.count()
    distintos = df.select(chave).distinct().count()
    nulos = df.filter(F.col(chave).isNull()).count()

    if total != distintos or nulos > 0:
        logger.error("%s: linhas=%s | chaves distintas=%s | nulas=%s", nome, total, distintos, nulos)
        raise ValueError(f"Chave {chave} de {nome} não é única ou tem nulos.")

    logger.info("%s: chave %s única e sem nulos (%s registros).", nome, chave, f"{total:,}")


def load(df, caminho):
    logger.info("Salvando camada Silver em: %s", caminho)
    try:
        Path("data/silver").mkdir(parents=True, exist_ok=True)
        df.coalesce(1).write.mode("overwrite").parquet(caminho)
    except Exception:
        logger.exception("Falha ao salvar a camada Silver: %s", caminho)
        raise
    logger.info("Arquivo salvo com sucesso: %s", caminho)


def validar_cobertura(spark, cias, ramos):
    for nome, caminho in [("susep_seguros", SILVER_SEGUROS), ("susep_uf", SILVER_UF)]:
        if not Path(caminho).exists():
            logger.warning("Silver %s não encontrada; cobertura não verificada.", nome)
            continue
        fato = spark.read.parquet(caminho)
        empresas = fato.select("coenti").distinct().join(cias.select("coenti"), "coenti", "left_anti").count()
        ramos_sem = fato.select("coramo").distinct().join(ramos.select("coramo"), "coramo", "left_anti").count()
        logger.info("Cobertura %s: empresas sem dimensão=%s | ramos sem dimensão=%s", nome, empresas, ramos_sem)


def main():
    logger.info("===== Início da execução: transform_susep_dimensoes_silver =====")

    spark = (
        SparkSession.builder.appName("transform_susep_dimensoes_silver")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        cias = transformar_cias(extract(spark, BRONZE_CIAS))
        verificar_chave(cias, "coenti", "susep_cias")
        load(cias, SILVER_CIAS)

        ramos = transformar_ramos(extract(spark, BRONZE_RAMOS))
        verificar_chave(ramos, "coramo", "susep_ramos")
        load(ramos, SILVER_RAMOS)

        validar_cobertura(spark, cias, ramos)
        logger.info("Pipeline Silver das dimensões concluído com sucesso!")
    except Exception:
        logger.error("Pipeline finalizado com erro. Consulte os detalhes acima.")
        raise
    finally:
        spark.stop()
        logger.info("===== Fim da execução: transform_susep_dimensoes_silver =====\n")


if __name__ == "__main__":
    main()  