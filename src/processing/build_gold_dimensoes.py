import logging
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_SEGUROS = "data/silver/susep_seguros.parquet"
SILVER_UF = "data/silver/susep_uf.parquet"
SILVER_CIAS = "data/silver/susep_cias.parquet"
SILVER_RAMOS = "data/silver/susep_ramos.parquet"
GOLD_DIR = "data/gold"
LOG_FILE = "logs/processing.log"

MESES = [
    "janeiro", "fevereiro", "março", "abril", "maio", "junho",
    "julho", "agosto", "setembro", "outubro", "novembro", "dezembro",
]

# uf, nome, regiao, codigo IBGE da UF
ESTADOS = [
    ("AC", "Acre", "Norte", 12), ("AL", "Alagoas", "Nordeste", 27),
    ("AM", "Amazonas", "Norte", 13), ("AP", "Amapá", "Norte", 16),
    ("BA", "Bahia", "Nordeste", 29), ("CE", "Ceará", "Nordeste", 23),
    ("DF", "Distrito Federal", "Centro-Oeste", 53), ("ES", "Espírito Santo", "Sudeste", 32),
    ("GO", "Goiás", "Centro-Oeste", 52), ("MA", "Maranhão", "Nordeste", 21),
    ("MG", "Minas Gerais", "Sudeste", 31), ("MS", "Mato Grosso do Sul", "Centro-Oeste", 50),
    ("MT", "Mato Grosso", "Centro-Oeste", 51), ("PA", "Pará", "Norte", 15),
    ("PB", "Paraíba", "Nordeste", 25), ("PE", "Pernambuco", "Nordeste", 26),
    ("PI", "Piauí", "Nordeste", 22), ("PR", "Paraná", "Sul", 41),
    ("RJ", "Rio de Janeiro", "Sudeste", 33), ("RN", "Rio Grande do Norte", "Nordeste", 24),
    ("RO", "Rondônia", "Norte", 11), ("RR", "Roraima", "Norte", 14),
    ("RS", "Rio Grande do Sul", "Sul", 43), ("SC", "Santa Catarina", "Sul", 42),
    ("SE", "Sergipe", "Nordeste", 28), ("SP", "São Paulo", "Sudeste", 35),
    ("TO", "Tocantins", "Norte", 17),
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
logger = logging.getLogger("build_gold_dimensoes")


def ler_silver(spark, caminho):
    if not Path(caminho).exists():
        logger.error("Silver não encontrada: %s", caminho)
        raise FileNotFoundError(f"Arquivo não encontrado: {caminho}")
    return spark.read.parquet(caminho)


def construir_dim_tempo(spark, seguros, uf):
    faixa = (
        seguros.select("damesano").union(uf.select("damesano"))
        .agg(F.min("damesano").alias("minimo"), F.max("damesano").alias("maximo"))
        .collect()[0]
    )
    inicio, fim = int(faixa["minimo"]), int(faixa["maximo"])
    logger.info("dim_tempo: gerando meses de %s a %s", inicio, fim)

    linhas = []
    ano, mes = divmod(inicio, 100)
    while ano * 100 + mes <= fim:
        linhas.append((
            ano * 100 + mes, ano, mes, (mes - 1) // 3 + 1, (mes - 1) // 6 + 1,
            f"{ano}-{mes:02d}", MESES[mes - 1], date(ano, mes, 1),
        ))
        mes += 1
        if mes > 12:
            mes, ano = 1, ano + 1

    schema = (
        "sk_tempo bigint, ano int, mes int, trimestre int, semestre int, "
        "ano_mes string, nome_mes string, data_inicio date"
    )
    return spark.createDataFrame(linhas, schema)


def construir_dim_empresa(spark):
    return ler_silver(spark, SILVER_CIAS).select("coenti", "noenti")


def construir_dim_produto(spark, seguros):
    ramos = (
        ler_silver(spark, SILVER_RAMOS).select("coramo", "noramo")
        .withColumn("legado", F.lit(False))
        .withColumn("primeiro_periodo", F.lit(None).cast("bigint"))
        .withColumn("ultimo_periodo", F.lit(None).cast("bigint"))
    )
    legados = (
        seguros.groupBy("coramo")
        .agg(F.min("damesano").alias("primeiro_periodo"), F.max("damesano").alias("ultimo_periodo"))
        .join(ramos.select("coramo"), "coramo", "left_anti")
        .withColumn("noramo", F.concat(F.lit("Ramo legado (código "), F.col("coramo").cast("string"), F.lit(")")))
        .withColumn("legado", F.lit(True))
        .select("coramo", "noramo", "legado", "primeiro_periodo", "ultimo_periodo")
    )
    logger.info("dim_produto: %s ramos oficiais + %s ramos legados", ramos.count(), legados.count())
    return ramos.unionByName(legados)


def construir_dim_estado(spark):
    return spark.createDataFrame(
        ESTADOS, "uf string, nome_estado string, regiao string, codigo_ibge int"
    )


def validar_dimensao(nome, dim, chave, fatos):
    total = dim.count()
    distintos = dim.select(chave).distinct().count()
    nulos = dim.filter(F.col(chave).isNull()).count()
    if total != distintos or nulos > 0:
        logger.error("%s: linhas=%s | chaves distintas=%s | nulas=%s", nome, total, distintos, nulos)
        raise ValueError(f"Chave {chave} de {nome} não é única ou tem nulos.")

    for nome_fato, fato, coluna_fato in fatos:
        orfaos = (
            fato.select(F.col(coluna_fato).alias("_chave_fato")).distinct()
            .join(
                dim.select(F.col(chave).alias("_chave_dim")),
                F.col("_chave_fato") == F.col("_chave_dim"),
                "left_anti",
            )
            .count()
        )
        logger.info("%s vs %s: chaves da fato sem dimensão=%s", nome, nome_fato, orfaos)
        if orfaos > 0:
            raise ValueError(f"{nome}: {orfaos} chaves de {nome_fato} sem correspondência.")

    logger.info("%s: %s registros, chave %s única e com cobertura completa.", nome, f"{total:,}", chave)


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


def main():
    logger.info("===== Início da execução: build_gold_dimensoes =====")

    spark = (
        SparkSession.builder.appName("build_gold_dimensoes")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        seguros = ler_silver(spark, SILVER_SEGUROS).select("damesano", "coenti", "coramo")
        uf = ler_silver(spark, SILVER_UF).select("damesano", "coenti", "coramo", "uf")
        fatos = [("susep_seguros", seguros), ("susep_uf", uf)]

        dim_tempo = construir_dim_tempo(spark, seguros, uf)
        validar_dimensao("dim_tempo", dim_tempo, "sk_tempo", [(n, f, "damesano") for n, f in fatos])
        load(dim_tempo, "dim_tempo")

        dim_empresa = construir_dim_empresa(spark)
        validar_dimensao("dim_empresa", dim_empresa, "coenti", [(n, f, "coenti") for n, f in fatos])
        load(dim_empresa, "dim_empresa")

        dim_produto = construir_dim_produto(spark, seguros)
        validar_dimensao("dim_produto", dim_produto, "coramo", [(n, f, "coramo") for n, f in fatos])
        load(dim_produto, "dim_produto")

        dim_estado = construir_dim_estado(spark)
        validar_dimensao("dim_estado", dim_estado, "uf", [("susep_uf", uf, "uf")])
        load(dim_estado, "dim_estado")

        logger.info("Dimensões da Gold concluídas com sucesso!")
    except Exception:
        logger.error("Pipeline finalizado com erro. Consulte os detalhes acima.")
        raise
    finally:
        spark.stop()
        logger.info("===== Fim da execução: build_gold_dimensoes =====\n")


if __name__ == "__main__":
    main()