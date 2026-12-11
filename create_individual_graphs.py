#!/usr/bin/env python3
"""Graphiques et tableau de résultats, à partir de 3 mesures par configuration.

    python create_individual_graphs.py results [--out .] [--cv-max 10]

Lit results/<label>/<mode>_<label>_r<k>.json.d/part-*  (label = 2n, 4n, 6n ; k = 1, 2, 3 ; mode = pr, ppr).
Pour chaque (mode, workers) : moyenne, écart-type et coefficient de variation (CV = écart-type / moyenne)
des mesures du temps par itération et de la préparation.

Écrit à la racine du dépôt (comme dans les exemples du cours) :
  graph1_execution_time.png   temps par itération vs workers (barres d'erreur = écart-type) + idéal 1/n
  graph2_speedup.png          accélération vs idéal
  graph3_scaling.png          efficacité de passage à l'échelle (accélération / idéal, en %)
  graph4_preparation_time.png préparation (lecture, listes de liens, partitionnement) vs workers
  results_full_times.txt      toutes les mesures + moyenne ± écart-type + CV + accélération
Un avertissement est affiché pour tout CV supérieur à --cv-max (%) ou toute configuration avec moins de 3 mesures.
"""
import argparse
import glob
import json
import os
import re
import statistics as st

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

NAME = {"pr": "PageRank", "ppr": "PPR (Nantes)"}


def load(results):
    data = {}                                    # (mode, workers) -> {run: dict}
    for d in glob.glob(os.path.join(results, "*", "*_r*.json*")):
        m = re.match(r"(pr|ppr)_(\d+)n_r(\d+)\.json(\.d)?$", os.path.basename(d))
        if not m:
            continue
        files = glob.glob(os.path.join(d, "part-*")) if os.path.isdir(d) else [d]   # dossier sur gs://, fichier en local
        if files:
            with open(files[0]) as f:
                data.setdefault((m.group(1), int(m.group(2))), {})[int(m.group(3))] = json.load(f)
    return data


def stats(values):
    mean = st.mean(values)
    sd = st.stdev(values) if len(values) > 1 else 0.0
    return mean, sd, (100 * sd / mean if mean else 0.0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results")
    ap.add_argument("--out", default=".")
    ap.add_argument("--cv-max", type=float, default=10.0, help="CV (%%) au-delà duquel on avertit")
    ap.add_argument("--stat", choices=["iter_mean_seconds", "iter_median_seconds"], default="iter_mean_seconds",
                    help="statistique par run : moyenne ou médiane sur les 20 itérations")
    a = ap.parse_args()
    data = load(a.results)
    if not data:
        raise SystemExit("aucun résultat trouvé (attendu : results/<label>/<mode>_<label>_r<k>.json.d/part-*)")
    os.makedirs(a.out, exist_ok=True)
    workers = sorted({w for _, w in data})
    modes = [m for m in ("pr", "ppr") if any(k[0] == m for k in data)]

    agg = {}                                     # (mode, w) -> dict de stats
    for (m, w), runs in sorted(data.items()):
        it = [runs[k][a.stat] for k in sorted(runs)]
        pr_ = [runs[k]["prep_seconds"] for k in sorted(runs)]
        agg[(m, w)] = dict(n=len(runs), it=it, prep=pr_, it_s=stats(it), prep_s=stats(pr_))
        if len(runs) < 3:
            print(f"ATTENTION {NAME[m]} {w} workers : seulement {len(runs)} mesure(s) (3 demandées)")
        for what, (mean, sd, cv) in (("temps/itération", agg[(m, w)]["it_s"]), ("préparation", agg[(m, w)]["prep_s"])):
            if cv > a.cv_max:
                print(f"ATTENTION variance : {NAME[m]} {w} workers, {what} : CV = {cv:.1f} % > {a.cv_max} %")

    def curve(m, key):
        ws = [w for w in workers if (m, w) in agg]
        return ws, [agg[(m, w)][key][0] for w in ws], [agg[(m, w)][key][1] for w in ws]

    for fname, key, title, ylabel, ideal in [
        ("graph1_execution_time.png", "it_s", "Temps par itération (moyenne ± écart-type, 3 mesures)", "secondes / itération", True),
        ("graph4_preparation_time.png", "prep_s", "Préparation : lecture, listes de liens, partitionnement", "secondes", False),
    ]:
        plt.figure(figsize=(6, 4))
        for m in modes:
            ws, mu, sd = curve(m, key)
            plt.errorbar(ws, mu, yerr=sd, fmt="o-", capsize=4, label=NAME[m])
        if ideal:
            ws, mu, _ = curve(modes[0], key)
            plt.plot(ws, [mu[0] * ws[0] / w for w in ws], "k--", alpha=.5, label="idéal (1/n)")
        plt.xticks(workers); plt.xlabel("nombre de workers"); plt.ylabel(ylabel)
        plt.title(title, fontsize=10); plt.grid(alpha=.3); plt.legend(); plt.tight_layout()
        plt.savefig(os.path.join(a.out, fname), dpi=150); plt.close()

    plt.figure(figsize=(6, 4))
    for m in modes:
        ws, mu, _ = curve(m, "it_s")
        plt.plot(ws, [mu[0] / x for x in mu], "o-", label=NAME[m])
    plt.plot(workers, [w / workers[0] for w in workers], "k--", alpha=.5, label="idéal")
    plt.xticks(workers); plt.xlabel("nombre de workers"); plt.ylabel(f"accélération (réf. {workers[0]} workers)")
    plt.title("Accélération du temps par itération (moyennes)", fontsize=10)
    plt.grid(alpha=.3); plt.legend(); plt.tight_layout()
    plt.savefig(os.path.join(a.out, "graph2_speedup.png"), dpi=150); plt.close()

    plt.figure(figsize=(6, 4))
    for m in modes:
        ws, mu, _ = curve(m, "it_s")
        plt.plot(ws, [100 * (mu[0] / x) / (w / ws[0]) for w, x in zip(ws, mu)], "o-", label=NAME[m])
    plt.axhline(100, color="k", ls="--", alpha=.5, label="idéal (100 %)")
    plt.xticks(workers); plt.xlabel("nombre de workers"); plt.ylabel("efficacité (%)")
    plt.title("Passage à l'échelle : accélération / accélération idéale", fontsize=10)
    plt.grid(alpha=.3); plt.legend(); plt.tight_layout()
    plt.savefig(os.path.join(a.out, "graph3_scaling.png"), dpi=150); plt.close()

    rows = ["| Workers | Mode | Mesures (s/itération) | Moyenne ± écart-type | CV | Préparation (s), moy. ± écart-type | Accélération | Efficacité |",
            "|---|---|---|---|---|---|---|---|"]
    for m in modes:
        base = agg[(m, workers[0])]["it_s"][0] if (m, workers[0]) in agg else None
        for w in workers:
            if (m, w) in agg:
                g = agg[(m, w)]
                mean, sd, cv = g["it_s"]; pm, ps, _ = g["prep_s"]
                sp = base / mean
                rows.append(f"| {w} | {NAME[m]} | {' ; '.join(f'{x:.2f}' for x in g['it'])} | {mean:.2f} ± {sd:.2f} | "
                            f"{cv:.1f} % | {pm:.1f} ± {ps:.1f} | {sp:.2f}× | {100 * sp / (w / workers[0]):.0f} % |")
    with open(os.path.join(a.out, "results_full_times.txt"), "w") as f:
        f.write("\n".join(rows) + "\n")
    print("\n".join(rows))


if __name__ == "__main__":
    main()
