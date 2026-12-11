#!/usr/bin/env python3
"""PageRank et PageRank personnalisé (PPR) en PySpark DataFrame (ni RDD, ni GraphFrames).

    r(p) <- (1-d)·v(p) + d·( sum_{u->p} r(u)/deg(u) + v(p)·D )

D = somme des rangs des pages sans lien sortant (redistribuée selon v).
PR : v = 1/N ; PPR : v = 1 sur la page cible (Nantes), 0 ailleurs. r_0 = v.

Co-partitionnement sans RDD.partitionBy
---------------------------------------
Deux DataFrames sortis d'un groupBy/distinct sur leur clé, avec le même
spark.sql.shuffle.partitions = P, ont tous deux la partition
HashPartitioning(clé, P). Pour une jointure sur ces clés, Spark voit que les deux côtés
sont déjà compatibles et n'ajoute AUCUN Exchange :

    links (src, deg, dsts)  : groupBy(src)  -> HashPartitioning(src, P), persisté
    ranks (id, rank, dang)  : sortie du groupBy(id) de l'itération précédente
                              -> HashPartitioning(id, P)

Une itération = jointure locale links/ranks, explode des voisins, UN seul Exchange
(regroupement des contributions par page destination), qui redonne des rangs en
HashPartitioning(id, P) pour l'itération suivante.

Lignée : localCheckpoint(eager=True) à chaque itération. Le partitionnement de sortie
est conservé par le checkpoint (LogicalRDD garde l'outputPartitioning du plan exécuté),
sauf si AQE a fusionné les partitions du shuffle : d'où --aqe off par défaut, et le
contrôle de plan fait à l'exécution (nombre d'Exchange compté dans le plan).
"""
import argparse
import contextlib
import io
import json
import os
import re
import statistics
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F


# --------------------------------------------------------------------------- Spark

def build_spark(app, partitions, aqe="off"):
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.shuffle.partitions", str(partitions))
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")
         # le filtre Bloom runtime ajoute un job (et un Exchange SinglePartition) par itération
         .config("spark.sql.optimizer.runtime.bloomFilter.enabled", "false"))
    if aqe == "off":
        b = b.config("spark.sql.adaptive.enabled", "false")
    elif aqe == "on":
        b = b.config("spark.sql.adaptive.enabled", "true")
    elif aqe == "on-nocoalesce":
        b = (b.config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
             .config("spark.sql.adaptive.skewJoin.enabled", "false")
             .config("spark.sql.adaptive.localShuffleReader.enabled", "false"))
    else:
        raise ValueError(aqe)
    return b.getOrCreate()


def write_text(spark, path, text):
    """Écrit un petit fichier texte, en local ou sur gs:// (le driver Dataproc est sur le maître,
    un open() local disparaîtrait avec le cluster)."""
    if "://" in path:
        (spark.createDataFrame([(text,)], "value string").coalesce(1)
         .write.mode("overwrite").text(path))
    else:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w") as f:
            f.write(text)


def plan_text(df):
    """Plan physique de df, sans le détail des plans mis en cache.

    Le plan d'un DataFrame persisté (InMemoryRelation) est affiché avec son lignage,
    y compris l'Exchange qui l'a construit : il est déjà matérialisé et n'est PAS
    ré-exécuté à chaque itération. On le replie pour ne compter/montrer que ce qui
    s'exécute réellement.
    """
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    out, skip_below = [], None
    for line in buf.getvalue().splitlines():
        indent = len(line) - len(line.lstrip(" :+-|*()0123456789"))
        if skip_below is not None:
            if indent > skip_below:
                continue
            skip_below = None
        out.append(line)
        if "InMemoryRelation" in line:
            skip_below = indent
            out.append(" " * (indent + 3) + "... (plan du cache : déjà matérialisé, non ré-exécuté)")
    return "\n".join(out) + "\n"


def count_exchanges(text):
    return len(re.findall(r"\bExchange\b", text))


# ------------------------------------------------------------------------ algorithme

def teleport(mode, n, target_id):
    """v(id) sous forme de colonne Spark (référence la colonne `id`)."""
    if mode == "pr":
        return F.lit(1.0 / n)
    return F.when(F.col("id") == F.lit(target_id), F.lit(1.0)).otherwise(F.lit(0.0))


def prepare(spark, links_path, mode, target_id, partitions):
    """Lecture, construction des listes d'adjacence, partitionnement, rangs initiaux."""
    edges = spark.read.parquet(links_path)

    # (src, deg, dsts) ; collect_set dédoublonne les liens. Le groupBy fait un Exchange
    # hashpartitioning(src, P) : c'est le partitionnement des liens.
    links = (edges.groupBy("src").agg(F.collect_set("dst").alias("dsts"))
             .select("src", F.size("dsts").alias("deg"), "dsts")
             .persist(StorageLevel.MEMORY_AND_DISK))
    n_src, n_edges = links.agg(F.count(F.lit(1)), F.sum("deg")).first()

    # Ensemble des pages (sources ET cibles) : distinct -> hashpartitioning(id, P).
    ids = (edges.select(F.col("src").alias("id"))
           .union(edges.select(F.col("dst").alias("id"))).distinct())
    # dang = 1 si la page n'a aucun lien sortant (jointure sans shuffle, même partitionnement)
    s = links.select(F.col("src").alias("s"))
    pages = (ids.join(s, F.col("id") == F.col("s"), "left")
             .select("id", F.col("s").isNull().cast("int").alias("dang")))
    n = pages.count()
    if mode == "ppr":
        found = pages.where(F.col("id") == target_id).count()
        if found != 1:
            raise SystemExit(f"la page cible {target_id} n'est pas dans le graphe")
    v = teleport(mode, n, target_id)
    ranks = pages.select("id", v.alias("rank"), "dang").localCheckpoint(eager=True)
    return links, ranks, dict(n_pages=n, n_sources=n_src, n_edges=n_edges)


def mass(ranks):
    """(somme des rangs, masse des pages sans lien sortant D) : petit job séparé."""
    tot, dang = ranks.agg(F.sum("rank"), F.sum(F.col("rank") * F.col("dang"))).first()
    return float(tot), float(dang)


def iteration(links, ranks, mode, n, target_id, d, dangling_mass):
    contrib = (links.join(ranks.select("id", "rank").hint("shuffle_hash"), links["src"] == ranks["id"])
               .select(F.explode("dsts").alias("id"),
                       (F.col("rank") / F.col("deg")).alias("c"),
                       F.lit(0).alias("dang")))
    # chaque page apparaît au moins une fois (contribution nulle) : pages sans lien entrant
    zero = ranks.select("id", F.lit(0.0).alias("c"), "dang")
    agg = (contrib.unionByName(zero)
           .groupBy("id")                                   # <-- le seul Exchange
           .agg(F.sum("c").alias("s"), F.max("dang").alias("dang")))
    v = teleport(mode, n, target_id)
    return agg.select("id",
                      ((1.0 - d) * v + d * (F.col("s") + v * F.lit(dangling_mass))).alias("rank"),
                      "dang")


def run_pagerank(spark, links_path, mode="pr", target_id=67453, iterations=20, d=0.85,
                 partitions=96, check_plans=(0, 1)):
    t0 = time.time()
    links, ranks, stats = prepare(spark, links_path, mode, target_id, partitions)
    n = stats["n_pages"]
    prep_s = time.time() - t0

    tot, dang = mass(ranks)
    sums = [tot]
    iter_s, mass_s, plans = [], [], {}
    for k in range(iterations):
        new = iteration(links, ranks, mode, n, target_id, d, dang)
        if k in check_plans or k == iterations - 1:
            txt = plan_text(new)
            plans[k] = dict(exchanges=count_exchanges(txt), text=txt)
        t1 = time.time()
        new = new.localCheckpoint(eager=True)       # exécute l'itération ET coupe la lignée
        iter_s.append(time.time() - t1)
        ranks = new
        t2 = time.time()
        tot, dang = mass(ranks)
        mass_s.append(time.time() - t2)
        sums.append(tot)

    # le plan de l'itération suivante repose sur un rang checkpointé : partitionnement conservé ?
    final_nparts = ranks.rdd.getNumPartitions()
    return dict(ranks=ranks, links=links, stats=stats, prep_s=prep_s, iter_s=iter_s, mass_s=mass_s,
                sums=sums, plans=plans, rank_partitions=final_nparts)


# ---------------------------------------------------------------------------- sortie

def top_with_titles(ranks, titles, k):
    """Top k par rang ; les titres sont cherchés seulement pour ces k ids (pas de jointure sur toute la table)."""
    top = ranks.orderBy(F.col("rank").desc()).limit(k).collect()
    ids = [r["id"] for r in top]
    names = {r["id"]: r["title"] for r in titles.where(F.col("id").isin(ids)).collect()}
    return [dict(id=r["id"], title=names.get(r["id"]), rank=r["rank"]) for r in top]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--links", required=True, help="links.parquet produit par convert.py")
    ap.add_argument("--titles", required=True, help="titles.parquet produit par convert.py")
    ap.add_argument("--mode", choices=["pr", "ppr"], required=True)
    ap.add_argument("--target-id", type=int, default=67453, help="page de téléportation du PPR (Nantes)")
    ap.add_argument("--target-title", default=None, help="si donné, retrouve l'id par le titre (ex. instantané 2008)")
    ap.add_argument("--iterations", type=int, default=20)
    ap.add_argument("--damping", type=float, default=0.85)
    ap.add_argument("--partitions", type=int, default=96,
                    help="P : identique pour les 3 configurations (96 = multiple de 8, 16 et 24 cœurs)")
    ap.add_argument("--aqe", choices=["off", "on", "on-nocoalesce"], default="off")
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--label", default="run", help="étiquette de la configuration (ex. 4n)")
    ap.add_argument("--run", type=int, default=1,
                    help="numéro de la répétition (1, 2, 3) : 3 mesures par configuration pour la variance ; "
                         "les rangs ne sont écrits que pour --run 1")
    ap.add_argument("--out", required=True, help="dossier de résultats")
    args = ap.parse_args()

    spark = build_spark(f"pagerank-{args.mode}-{args.label}-r{args.run}", args.partitions, args.aqe)
    spark.sparkContext.setLogLevel("WARN")
    titles = spark.read.parquet(args.titles)

    target = args.target_id
    if args.mode == "ppr" and args.target_title:
        rows = titles.where(F.col("title") == args.target_title).select("id").collect()
        if len(rows) != 1:
            raise SystemExit(f"titre {args.target_title!r} : {len(rows)} correspondance(s)")
        target = rows[0]["id"]

    res = run_pagerank(spark, args.links, args.mode, target, args.iterations, args.damping, args.partitions)
    ranks = res["ranks"]

    # 1) les mesures d'abord : elles ne doivent jamais dépendre de l'étape de sortie
    iters = res["iter_s"]
    summary = dict(
        label=args.label, run=args.run, mode=args.mode, target_id=target if args.mode == "ppr" else None,
        iterations=args.iterations, damping=args.damping, partitions=args.partitions, aqe=args.aqe,
        default_parallelism=spark.sparkContext.defaultParallelism, **res["stats"],
        prep_seconds=round(res["prep_s"], 2),
        iter_seconds=[round(x, 2) for x in iters],
        iter_mean_seconds=round(statistics.mean(iters), 2),
        iter_median_seconds=round(statistics.median(iters), 2),
        mass_check_seconds_mean=round(statistics.mean(res["mass_s"]), 2),
        sum_of_ranks_min=min(res["sums"]), sum_of_ranks_max=max(res["sums"]),
        max_abs_deviation_from_1=max(abs(x - 1.0) for x in res["sums"]),
        rank_partitions_after_checkpoint=res["rank_partitions"],
        exchanges_per_iteration={str(k): v["exchanges"] for k, v in res["plans"].items()})
    write_text(spark, f"{args.out}/{args.mode}_{args.label}_r{args.run}.json.d",
               json.dumps(summary, indent=2, ensure_ascii=False))
    write_text(spark, f"{args.out}/{args.mode}_{args.label}_r{args.run}_plan.txt.d",
               "".join(f"=== itération {k} : {v['exchanges']} Exchange ===\n{v['text']}\n"
                       for k, v in sorted(res["plans"].items())))
    print(json.dumps(summary, indent=2))

    # 2) sortie (rangs + top k), seulement pour la répétition 1 ; un échec ici n'invalide pas les mesures
    if args.run == 1:
        try:
            ranks.select("id", "rank").write.mode("overwrite").parquet(f"{args.out}/{args.mode}.parquet")
            top = top_with_titles(ranks, titles, args.top)
            summary["top"] = top
            write_text(spark, f"{args.out}/{args.mode}_{args.label}_r{args.run}.json.d",
                       json.dumps(summary, indent=2, ensure_ascii=False))
            for i, r in enumerate(top, 1):
                print(f"{i:2d}. {r['title']}  ({r['id']})  {r['rank']:.6e}")
        except Exception as e:                                      # noqa: BLE001
            print(f"[AVERTISSEMENT] sortie (rangs / top) échouée, mesures conservées : {str(e)[:300]}")
    spark.stop()


if __name__ == "__main__":
    main()
