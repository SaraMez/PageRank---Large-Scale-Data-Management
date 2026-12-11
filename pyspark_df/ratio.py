#!/usr/bin/env python3
"""Rapport PPR(p) / PR(p) : ce qui est propre à Nantes, une fois retiré ce qui est central partout.

Les deux tables (id, rank) viennent de pagerank_core.py --mode pr / --mode ppr sur le même graphe.
On écarte les pages dont le PPR est sous le seuil  tau = factor / N  (N = nombre de pages).
Un balayage de `factor` est imprimé pour justifier le choix (nombre de pages gardées et
part de la masse PPR qu'elles représentent).
"""
import argparse
import json
import os

from pyspark.sql import SparkSession, functions as F


def write_text(spark, path, text):
    if "://" in path:
        spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)
    else:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w") as f:
            f.write(text)


def md_table(rows, cols):
    out = ["| # | " + " | ".join(cols) + " |", "|---|" + "---|" * len(cols)]
    for i, r in enumerate(rows, 1):
        out.append(f"| {i} | " + " | ".join(r[c] for c in cols) + " |")
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pr", required=True)
    ap.add_argument("--ppr", required=True)
    ap.add_argument("--titles", required=True)
    ap.add_argument("--factor", type=float, default=10.0, help="seuil PPR >= factor/N")
    ap.add_argument("--sweep", default="0.1,1,10,100,1000")
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--out", required=True, help="préfixe de sortie : <out>.json et <out>.md")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("ppr-over-pr").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    titles = spark.read.parquet(args.titles)
    pr = spark.read.parquet(args.pr).withColumnRenamed("rank", "pr")
    ppr = spark.read.parquet(args.ppr).withColumnRenamed("rank", "ppr")
    j = ppr.join(pr, "id").persist()
    n = j.count()
    total_ppr = j.agg(F.sum("ppr")).first()[0]

    sweep = []
    for f in [float(x) for x in args.sweep.split(",")]:
        kept, mass = j.where(F.col("ppr") >= f / n).agg(F.count(F.lit(1)), F.sum("ppr")).first()
        sweep.append(dict(factor=f, threshold=f / n, pages_kept=kept, ppr_mass_kept=(mass or 0.0) / total_ppr))

    def top(df, order, k):
        # tri secondaire par ppr : l'ordre des ex aequo de ratio est reproductible ;
        # titres cherchés seulement pour les k ids retenus (pas de jointure sur toute la table)
        keys = [F.col(order).desc()] + ([F.col("ppr").desc()] if order != "ppr" else [])
        rows = df.orderBy(*keys).limit(k).collect()
        names = {r["id"]: r["title"]
                 for r in titles.where(F.col("id").isin([r["id"] for r in rows])).collect()}
        return [dict(id=r["id"], title=names.get(r["id"]), ppr=r["ppr"], pr=r["pr"], ratio=r["ratio"]) for r in rows]

    j = j.withColumn("ratio", F.col("ppr") / F.col("pr"))
    top_ppr = top(j, "ppr", args.top)
    top_ratio = top(j.where(F.col("ppr") >= args.factor / n), "ratio", args.top)

    res = dict(n_pages=n, factor=args.factor, threshold=args.factor / n, sweep=sweep,
               top_ppr=top_ppr, top_ratio=top_ratio)
    write_text(spark, args.out + ".json.d", json.dumps(res, indent=2, ensure_ascii=False))

    fmt = lambda r: dict(title=str(r["title"]), ppr=f"{r['ppr']:.3e}", pr=f"{r['pr']:.3e}", ratio=f"{r['ratio']:.1f}")
    md = [f"N = {n} pages ; seuil PPR >= {args.factor}/N = {args.factor / n:.3e}\n",
          "Balayage du seuil :\n",
          "| facteur | seuil | pages gardées | part de la masse PPR |", "|---|---|---|---|"]
    md += [f"| {s['factor']} | {s['threshold']:.2e} | {s['pages_kept']} | {s['ppr_mass_kept']:.4f} |" for s in sweep]
    md += ["\nTop PPR :\n", md_table([fmt(r) for r in top_ppr], ["title", "ppr", "pr", "ratio"]),
           "\nTop PPR/PR :\n", md_table([fmt(r) for r in top_ratio], ["title", "ppr", "pr", "ratio"])]
    write_text(spark, args.out + ".md.d", "\n".join(md) + "\n")
    print("\n".join(md))
    spark.stop()


if __name__ == "__main__":
    main()
