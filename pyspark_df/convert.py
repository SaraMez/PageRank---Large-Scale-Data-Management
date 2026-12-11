#!/usr/bin/env python3
"""Conversion one-shot de WikiLinkGraphs (TSV .gz) vers du parquet splittable.

Un .gz n'est pas découpable : Spark le lit avec UNE seule tâche, quelle que soit la
taille du cluster. On paie donc cette lecture mono-cœur une seule fois ici, puis tout
le reste (2, 4, 6 nœuds ; PageRank, PPR ; instantané 2008) part de parquet, découpé
en --partitions fichiers lus en parallèle.

Sorties dans <out>/ :
  links.parquet   (src long, dst long)   une ligne par lien
  titles.parquet  (id long, title string) une ligne par page

Échantillonnage (--fraction < 1) : on garde TOUTES les listes de liens sortants d'un
sous-ensemble de pages sources (choisi par hachage de l'id, donc reproductible), plus
la page --keep-id (Nantes) pour que le PPR ait un point de départ. C'est mieux qu'un
échantillon de lignes au hasard, qui amputerait chaque liste de liens de 90 %.
"""
import argparse
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

SCHEMA = StructType([
    StructField("page_id_from", LongType()),
    StructField("page_title_from", StringType()),
    StructField("page_id_to", LongType()),
    StructField("page_title_to", StringType()),
])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("input", help="fichier .csv.gz (ou TSV non compressé / dossier) WikiLinkGraphs")
    ap.add_argument("out", help="dossier de sortie")
    ap.add_argument("--fraction", type=float, default=1.0, help="fraction des pages sources gardées (0.1 = 10 %%)")
    ap.add_argument("--keep-id", type=int, default=67453, help="page toujours gardée (Nantes = 67453)")
    ap.add_argument("--partitions", type=int, default=96, help="nombre de fichiers parquet produits")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("wikilinks-convert").getOrCreate()
    t0 = time.time()

    raw = (spark.read
           .option("sep", "\t").option("header", True)
           # titres Wikipedia : guillemets et antislashs possibles -> pas de quoting CSV
           .option("quote", "").option("escape", "")
           .option("mode", "DROPMALFORMED")
           .schema(SCHEMA).csv(args.input)
           .select(F.col("page_id_from").alias("src"), F.col("page_title_from").alias("t_src"),
                   F.col("page_id_to").alias("dst"), F.col("page_title_to").alias("t_dst"))
           .where(F.col("src").isNotNull() & F.col("dst").isNotNull()))

    if args.fraction < 1.0:
        buckets = 10000
        keep = (F.pmod(F.hash("src"), F.lit(buckets)) < int(args.fraction * buckets)) | (F.col("src") == args.keep_id)
        raw = raw.where(keep)

    # La lecture du .gz est mono-tâche : on répartit tout de suite pour que la suite
    # (écritures, déduplication des titres) soit parallèle, et on garde le résultat
    # pour ne décompresser le fichier qu'une seule fois.
    raw = raw.repartition(args.partitions).persist(StorageLevel.MEMORY_AND_DISK)

    (raw.select("src", "dst").write.mode("overwrite").parquet(f"{args.out}/links.parquet"))
    t1 = time.time()

    titles = (raw.select(F.col("src").alias("id"), F.col("t_src").alias("title"))
              .union(raw.select(F.col("dst").alias("id"), F.col("t_dst").alias("title")))
              .dropDuplicates(["id"]).repartition(max(1, args.partitions // 8)))
    titles.write.mode("overwrite").parquet(f"{args.out}/titles.parquet")
    raw.unpersist()
    t2 = time.time()

    n_links = spark.read.parquet(f"{args.out}/links.parquet").count()
    print(f"[convert] liens : {n_links}")
    print(f"[convert] lecture .gz + écriture liens : {t1 - t0:.1f}s ; titres : {t2 - t1:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
