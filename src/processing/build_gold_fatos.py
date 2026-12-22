import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_SEGUROS = "data/silver/susep_seguros.parquet"
SILVER_UF = "data/silver/susep_uf.parquet"
GOLD_DIR = "data/gold"
LOG_FILE = "logs/processing.log"

# Ultimo periodo em que o sinistro vem na coluna sinistro_direto (layout antigo)
ULTIMO_PERIODO_LAYOUT_ANTIGO = 201311

MEDIDAS_CONTABIL = [
    "premio_direto", "premio_de_seguros", "premio_retido", "premio_ganho",
    "sinistro_direto", "sinistro_retido", "desp_com", "premio_emitido2",
    "premio_emitido_cap", "despesa_resseguros", "sinistro_ocorrido",
    "receita_resseguro", "sinistros_ocorridos_cap",
    "recuperacao_sinistros_ocorridos_cap", "rvne", "conveniodpvat",
    "consorciosefundos",
]
MEDIDAS_UF = ["premio_dir", "premio_ret", "sin_dir", "prem_ret_liq", "salvados", "recuperacao"]

Path("logs").mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("build_gold_fatos")


def ler(spark, caminho):
    if not Path(caminho).exists():
        logger.error("Arquivo não encontrado: %s", caminho)
        raise FileNotFoundError(f"Arquivo não encontrado: {caminho}")
    return spark.read.parquet(caminho)


def construir_fato_contabil(seguros):
    logger.info("Construindo fato_contabil (grão: mês x empresa x grupo x ramo)")
    antigo = F.col("damesano") <= ULTIMO_PERIODO_LAYOUT_ANTIGO
    return (
        seguros.select(
            F.col("damesano").alias("sk_tempo"), "coenti", "cogrupo", "coramo", *MEDIDAS_CONTABIL
        )
        .withColumn(
            "sinistro_apurado",
            F.when(F.col("sk_tempo") <= ULTIMO_PERIODO_LAYOUT_ANTIGO, F.col("sinistro_direto"))
            .otherwise(F.col("sinistro_ocorrido")),
        )
        .withColumn(
            "regra_sinistro",
            F.when(F.col("sk_tempo") <= ULTIMO_PERIODO_LAYOUT_ANTIGO, F.lit("sinistro_direto"))
            .otherwise(F.lit("sinistro_ocorrido")),
        )
    )


def construir_fato_uf(uf):
    logger.info("Construindo fato_producao_uf (grão: mês x empresa x ramo x UF)")
    return uf.select(
        F.col("damesano").alias("sk_tempo"), "coenti", "coramo", "uf", "gracodigo",
        *MEDIDAS_UF, "ano",
    )


def load(df, nome, particionar_por_ano):
    caminho = f"{GOLD_DIR}/{nome}.parquet"
    logger.info("Salvando camada Gold em: %s", caminho)
    try:
        Path(GOLD_DIR).mkdir(parents=True, exist_ok=True)
        if particionar_por_ano:
            df.repartition("ano").write.mode("overwrite").partitionBy("ano").parquet(caminho)
        else:
            df.coalesce(1).write.mode("overwrite").parquet(caminho)
    except Exception:
        logger.exception("Falha ao salvar a camada Gold: %s", caminho)
        raise
    logger.info("Arquivo salvo com sucesso: %s", caminho)
    return caminho


def contar_orfaos(fato, coluna, dim, chave):
    return (
        fato.select(F.col(coluna).alias("_f")).distinct()
        .join(dim.select(F.col(chave).alias("_d")), F.col("_f") == F.col("_d"), "left_anti")
        .count()
    )


def validar_fato(spark, nome, caminho, silver, grao, fks, medidas):
    logger.info("Validando %s (releitura do disco)...", nome)
    fato = spark.read.parquet(caminho)

    total_fato = fato.count()
    total_silver = silver.count()
    if total_fato != total_silver:
        raise ValueError(f"{nome}: contagem divergente. Silver={total_silver} | Gold={total_fato}")

    nulos = fato.filter(" OR ".join(f"`{c}` IS NULL" for c in grao)).count()
    distintos = fato.select(grao).distinct().count()
    logger.info("%s: registros=%s | chaves nulas=%s | grão distinto=%s", nome, f"{total_fato:,}", nulos, f"{distintos:,}")
    if nulos > 0 or distintos != total_fato:
        raise ValueError(f"{nome}: grão {grao} não é único ou tem nulos.")

    for coluna, dim, chave, nome_dim in fks:
        orfaos = contar_orfaos(fato, coluna, dim, chave)
        logger.info("%s -> %s: chaves sem dimensão=%s", nome, nome_dim, orfaos)
        if orfaos > 0:
            raise ValueError(f"{nome}: {orfaos} chaves de {coluna} sem correspondência em {nome_dim}.")

    soma_fato = fato.agg(*[F.sum(m).alias(m) for m in medidas]).collect()[0].asDict()
    soma_silver = silver.agg(*[F.sum(m).alias(m) for m in medidas]).collect()[0].asDict()
    for m in medidas:
        diferenca = abs(soma_fato[m] - soma_silver[m])
        tolerancia = max(1.0, abs(soma_silver[m]) * 1e-9)
        logger.info("%s: soma %s | Gold=%.2f | Silver=%.2f", nome, m, soma_fato[m], soma_silver[m])
        if diferenca > tolerancia:
            raise ValueError(f"{nome}: soma de {m} diverge entre Silver e Gold.")

    logger.info("%s: validação OK.", nome)
    return fato


def registrar_sinistralidade(fato_contabil):
    linhas = (
        fato_contabil.withColumn("ano", (F.col("sk_tempo") / 100).cast("int"))
        .filter(F.col("ano").between(2010, 2016))
        .groupBy("ano")
        .agg(
            F.sum("sinistro_apurado").alias("sinistro"),
            F.sum("premio_ganho").alias("premio"),
        )
        .orderBy("ano")
        .collect()
    )
    for r in linhas:
        pct = r["sinistro"] / r["premio"] * 100 if r["premio"] else float("nan")
        logger.info(
            "Sinistralidade %s (sinistro_apurado/premio_ganho): %.1f%% | sinistro=%.1f bi | premio_ganho=%.1f bi",
            r["ano"], pct, r["sinistro"] / 1e9, r["premio"] / 1e9,
        )


def main():
    logger.info("===== Início da execução: build_gold_fatos =====")

    spark = (
        SparkSession.builder.appName("build_gold_fatos")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        dim_tempo = ler(spark, f"{GOLD_DIR}/dim_tempo.parquet")
        dim_empresa = ler(spark, f"{GOLD_DIR}/dim_empresa.parquet")
        dim_produto = ler(spark, f"{GOLD_DIR}/dim_produto.parquet")
        dim_estado = ler(spark, f"{GOLD_DIR}/dim_estado.parquet")

        seguros = ler(spark, SILVER_SEGUROS)
        uf = ler(spark, SILVER_UF)

        caminho = load(construir_fato_contabil(seguros), "fato_contabil", particionar_por_ano=False)
        fato_contabil = validar_fato(
            spark, "fato_contabil", caminho,
            seguros.withColumnRenamed("damesano", "sk_tempo"),
            ["sk_tempo", "coenti", "cogrupo", "coramo"],
            [
                ("sk_tempo", dim_tempo, "sk_tempo", "dim_tempo"),
                ("coenti", dim_empresa, "coenti", "dim_empresa"),
                ("coramo", dim_produto, "coramo", "dim_produto"),
            ],
            ["premio_ganho", "sinistro_direto", "sinistro_ocorrido"],
        )
        registrar_sinistralidade(fato_contabil)

        caminho = load(construir_fato_uf(uf), "fato_producao_uf", particionar_por_ano=True)
        validar_fato(
            spark, "fato_producao_uf", caminho,
            uf.withColumnRenamed("damesano", "sk_tempo"),
            ["sk_tempo", "coenti", "coramo", "uf"],
            [
                ("sk_tempo", dim_tempo, "sk_tempo", "dim_tempo"),
                ("coenti", dim_empresa, "coenti", "dim_empresa"),
                ("coramo", dim_produto, "coramo", "dim_produto"),
                ("uf", dim_estado, "uf", "dim_estado"),
            ],
            ["premio_dir", "sin_dir"],
        )

        logger.info("Fatos da Gold concluídas com sucesso!")
    except Exception:
        logger.error("Pipeline finalizado com erro. Consulte os detalhes acima.")
        raise
    finally:
        spark.stop()
        logger.info("===== Fim da execução: build_gold_fatos =====\n")


if __name__ == "__main__":
    main()