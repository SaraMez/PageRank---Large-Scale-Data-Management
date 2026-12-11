#!/usr/bin/env python3
"""Test sur petit graphe : convert.py -> pagerank_core.py contre numpy (mêmes 20 itérations)
et contre networkx.pagerank (convergé, avec personalization). Vérifie aussi la somme des
rangs, le nombre d'Exchange par itération et le partitionnement après checkpoint.

    python tests/test_small.py [--aqe off|on|on-nocoalesce]
"""
import argparse
import gzip
import os
import random
import subprocess
import sys
import tempfile

import networkx as nx
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "pyspark_df"))

import pagerank_core as pr  # noqa: E402

NANTES = 67453
D = 0.85


def make_graph(n=3000, seed=7):
    rnd = random.Random(seed)
    ids = rnd.sample(range(1, 60_000_000), n - 1) + [NANTES]      # grands ids : vérifie le type long
    g = nx.DiGraph()
    g.add_nodes_from(ids)
    for u in ids:
        if rnd.random() < 0.15:           # ~15 % de pages sans lien sortant (dangling)
            continue
        for _ in range(rnd.randint(1, 12)):
            # préférentiel : quelques hubs reçoivent beaucoup de liens ; auto-liens possibles
            v = ids[int(rnd.paretovariate(1.2)) % n] if rnd.random() < 0.6 else rnd.choice(ids)
            g.add_edge(u, v)
    # Nantes a des voisins
    for v in rnd.sample(ids, 30):
        g.add_edge(NANTES, v)
    # une page sans aucun lien (ni entrant ni sortant) n'existe pas dans le fichier de liens :
    # N = pages sources et cibles de liens, donc on les retire du graphe de référence
    g.remove_nodes_from(list(nx.isolates(g)))
    return g, list(g.nodes)


def write_tsv_gz(g, path):
    titles = {}
    for i, u in enumerate(g.nodes):
        titles[u] = "Nantes" if u == NANTES else f'Page "{i}" back\\slash'   # guillemets/antislash
    with gzip.open(path, "wt", encoding="utf-8") as f:
        f.write("page_id_from\tpage_title_from\tpage_id_to\tpage_title_to\n")
        for u, v in g.edges:
            f.write(f"{u}\t{titles[u]}\t{v}\t{titles[v]}\n")
    return titles


def numpy_reference(g, mode, iterations):
    nodes = list(g.nodes)
    idx = {u: i for i, u in enumerate(nodes)}
    n = len(nodes)
    deg = np.array([g.out_degree(u) for u in nodes], float)
    v = np.full(n, 1.0 / n) if mode == "pr" else np.zeros(n)
    if mode == "ppr":
        v[idx[NANTES]] = 1.0
    r = v.copy()
    src = np.array([idx[u] for u, _ in g.edges])
    dst = np.array([idx[w] for _, w in g.edges])
    dang = deg == 0
    for _ in range(iterations):
        s = np.zeros(n)
        np.add.at(s, dst, r[src] / deg[src])
        r = (1 - D) * v + D * (s + v * r[dang].sum())
    return {u: r[idx[u]] for u in nodes}


def compare(name, spark_ranks, ref, tol):
    diff = max(abs(spark_ranks[u] - ref[u]) for u in ref)
    ok = diff < tol
    print(f"  {name}: max|diff| = {diff:.2e}  (seuil {tol:.0e})  {'OK' if ok else 'ECHEC'}")
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--aqe", default="off", choices=["off", "on", "on-nocoalesce"])
    args = ap.parse_args()

    g, ids = make_graph()
    print(f"graphe : {g.number_of_nodes()} pages, {g.number_of_edges()} liens, "
          f"{sum(1 for u in g if g.out_degree(u) == 0)} sans lien sortant")
    ok_all = True
    with tempfile.TemporaryDirectory() as tmp:
        gz = os.path.join(tmp, "small.csv.gz")
        write_tsv_gz(g, gz)
        out = os.path.join(tmp, "parquet")
        subprocess.run([sys.executable, os.path.join(ROOT, "pyspark_df", "convert.py"), gz, out, "--partitions", "8"],
                       check=True, env={**os.environ, "PYSPARK_PYTHON": sys.executable},
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        P = 8
        spark = pr.build_spark("test-small", P, args.aqe)
        spark.sparkContext.setLogLevel("ERROR")
        links = os.path.join(out, "links.parquet")
        titles = spark.read.parquet(os.path.join(out, "titles.parquet"))
        t = {r["id"]: r["title"] for r in titles.collect()}
        print(f"  titres avec guillemets/antislash relus intacts : "
              f"{all(t[u].startswith('Page \"') or u == NANTES for u in g if u in t) and len(t) == len(g)}")

        for mode in ("pr", "ppr"):
            print(f"[{mode}] AQE={args.aqe}")
            res = pr.run_pagerank(spark, links, mode, NANTES, 20, D, P)
            got = {r["id"]: r["rank"] for r in res["ranks"].collect()}
            ok_all &= compare("20 itérations vs numpy", got, numpy_reference(g, mode, 20), 1e-12)
            dev = max(abs(s - 1) for s in res["sums"])
            print(f"  somme des rangs : écart max à 1 = {dev:.1e}")
            ok_all &= dev < 1e-12
            print(f"  Exchange par itération (plans) : { {k: v['exchanges'] for k, v in res['plans'].items()} }"
                  f" ; partitions des rangs après checkpoint : {res['rank_partitions']} (P={P})")
            if args.aqe == "off":
                ok_all &= all(v["exchanges"] == 1 for v in res["plans"].values())
                ok_all &= res["rank_partitions"] == P

            # convergé : 200 itérations vs networkx
            res2 = pr.run_pagerank(spark, links, mode, NANTES, 200, D, P, check_plans=())
            got2 = {r["id"]: r["rank"] for r in res2["ranks"].collect()}
            pers = None if mode == "pr" else {u: (1.0 if u == NANTES else 0.0) for u in g}
            nxr = nx.pagerank(g, alpha=D, personalization=pers, tol=1e-14, max_iter=2000)
            ok_all &= compare("200 itérations vs networkx.pagerank", got2, nxr, 1e-9)
            if mode == "pr":
                print("  --- plan de l'itération 1 (état stationnaire, rangs checkpointés) ---")
                print(res["plans"][1]["text"])
        spark.stop()
    print("TOUT OK" if ok_all else "ECHEC")
    sys.exit(0 if ok_all else 1)


if __name__ == "__main__":
    main()
