# PageRank et PageRank personnalisé (Nantes) sur Google Cloud Dataproc : PySpark DataFrame

**Projet** : pagerank-wikipedia
**Noms** : _À COMPLÉTER_ · **URL du dépôt** : _À COMPLÉTER_
**Dataset** : WikiLinkGraphs, Wikipedia EN, 1er mars 2018 (`enwiki.wikilink_graph.2018-03-01.csv.gz`, 2,4 Go compressé)
**Date** : Décembre 2026
**Région GCP** : europe-west1

> ⚠️ **État du dépôt** : le code est écrit et validé sur un petit graphe (section _Validation_, mesurée).
> Les sections marquées _À COMPLÉTER_ attendent les mesures du cluster : **aucun chiffre de performance
> ne figure encore dans ce README**.

## 🎯 Objectif du projet

Deux calculs sur le graphe des liens de Wikipedia, en **PySpark DataFrame** (ni RDD, ni GraphFrames) :

- **PageRank** classique : quelle est l'entité au centre de Wikipedia ?
- **PageRank personnalisé (PPR) depuis `Nantes`** (id 67453) : à quoi ressemble Wikipedia vu depuis Nantes ?

Puis une expérience : si le cluster grossit (2, 4, 6 workers, mêmes machines), le calcul va-t-il plus vite, et de combien ?

## 📋 Structure du dépôt

| Élément | Rôle |
|---|---|
| `pyspark_df/convert.py` | `.csv.gz` → parquet (`links`, `titles`), échantillonnage optionnel |
| `pyspark_df/pagerank_core.py` | PR / PPR : co-partitionnement, un seul Exchange par itération, lignée coupée, mesures, plans |
| `pyspark_df/ratio.py` | rapport PPR/PR avec seuil sur le PPR et balayage du seuil |
| `scripts/gcp.sh` | toutes les commandes Google Cloud en un script : `setup`, `cluster`, `convert`, `run` (3 répétitions), `resize`, `ratio`, `fetch`, `delete` |
| `create_individual_graphs.py` | moyenne, écart-type, CV sur 3 mesures ; `graph1`…`graph4` et `results_full_times.txt` |
| `tests/test_small.py` | validation sur petit graphe contre numpy et `networkx.pagerank` |
| `results/` | JSON de mesures et plans d'exécution de chaque run (sans les parquet) |

## 🔬 Méthodologie

### Algorithme

À chaque itération, pour chaque page p, avec d = 0,85 :

```
r(p) <- (1 - d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
```

- `D` = somme des rangs des pages sans lien sortant, redistribuée selon v (le rang n'est pas perdu).
- **PageRank** : v(p) = 1/N (N = pages sources et cibles). **PPR** : v(Nantes) = 1, v = 0 ailleurs.
- r₀ = v, **20 itérations**. La somme des rangs reste égale à 1 : elle est vérifiée à chaque itération.

### Phase 1 : validation sur petit graphe, puis 10 % des données

Avant de lancer le jeu complet, validation de l'implémentation, des mesures et des scripts sur :

- un petit graphe synthétique comparé à numpy et à `networkx.pagerank` (section _Validation_) ;
- **10 % des données** : `convert.py --fraction 0.1` garde les listes de liens **complètes** de 10 % des pages sources
  (tirées par hachage de l'id) plus `Nantes`. Un échantillon de lignes au hasard amputerait chaque liste de liens
  de 90 % et fausserait les degrés sortants.

_À COMPLÉTER : nombre de pages et de liens obtenus avec 10 %, temps de lecture du `.gz`._

### Phase 2 : expériences (3 mesures par configuration)

| Configuration | Calcul | Mesures | Jeu de données | Statut |
|---|---|---|---|---|
| 2 workers | PageRank, PPR | 3 + 3 | _À COMPLÉTER_ | _À COMPLÉTER_ |
| 4 workers | PageRank, PPR | 3 + 3 | _À COMPLÉTER_ | _À COMPLÉTER_ |
| 6 workers | PageRank, PPR | 3 + 3 | _À COMPLÉTER_ | _À COMPLÉTER_ |

Protocole : chaque (configuration × calcul) est mesuré **3 fois**, chaque mesure dans une application Spark neuve
(`--run 1`, `2`, `3`). On enregistre la **préparation** (lecture parquet, listes de liens, partitionnement, rangs
initiaux) **séparée** du temps par itération (moyenne sur les 20 itérations). `create_individual_graphs.py` calcule la
moyenne, l'écart-type et le **coefficient de variation** (CV = écart-type / moyenne) et avertit si CV > 10 %.

## ⚙️ Configuration technique

### Infrastructure GCP

```bash
# Configuration Dataproc (scripts/gcp.sh cluster)
Machine Type: n2-standard-4 (4 vCPU, 16 Go RAM), identique pour le maître et tous les workers
Master: 1 node
Workers: 2, 4, 6 (cluster agrandi avec scripts/gcp.sh resize : mêmes machines)
Région: europe-west1
Zone: europe-west1-b
Image: Dataproc 2.2 (Debian 12)
Garde-fous budget: --max-idle=60m --max-age=10h
```

### Paramètres Spark

```bash
# Paramètres communs (identiques pour 2, 4 et 6 workers)
spark.executor.cores = 2                  # 2 exécuteurs par worker
spark.executor.memory = 4g
spark.executor.memoryOverhead = 1g
spark.executor.instances = 4 | 8 | 12     # 2 par worker
spark.dynamicAllocation.enabled = false   # nombre d'exécuteurs fixe : mesures comparables, localCheckpoint sûr
spark.sql.shuffle.partitions = 96         # P, identique partout
spark.sql.autoBroadcastJoinThreshold = -1 # pas de broadcast : la jointure repose sur le co-partitionnement
spark.sql.adaptive.enabled = false        # AQE désactivé par défaut (voir plus bas)
spark.sql.optimizer.runtime.bloomFilter.enabled = false
```

### Le piège du `.gz`

Un `.gz` n'est pas découpable : Spark le lit avec **une seule tâche**, quelle que soit la taille du cluster.
Choix fait : **conversion unique** (`convert.py`) du `.gz` vers parquet découpé en 96 fichiers, puis
`repartition(96)` immédiatement après la lecture. La lecture mono-tâche est payée **une fois**, hors des mesures
2/4/6 workers. Tout le reste (PR, PPR, 2008) part du parquet.

### Co-partitionnement sans `partitionBy`

Deux DataFrames sortis d'un `groupBy`/`distinct` sur leur clé, avec le même `shuffle.partitions`, ont la même
partition `HashPartitioning(clé, P)`. Pour une jointure sur ces clés, Spark voit les deux côtés compatibles et
**n'ajoute aucun Exchange** (c'est la jointure « narrow » du cours).

- `links (src, deg, dsts)` : `groupBy(src)` + `collect_set(dst)`, persisté `MEMORY_AND_DISK`.
- `ranks (id, rank, dang)` : sortie du `groupBy(id)` de l'itération précédente.
- Une itération : jointure locale `links ⋈ ranks`, `explode(dsts)`, contribution `rank/deg`, union avec une
  contribution nulle par page, puis `groupBy(id)` : **le seul Exchange**.
- La masse `D` et la somme des rangs sont calculées par un petit job d'agrégation séparé après chaque itération
  (un scalaire ramené au driver) : il n'est pas dans le plan de l'itération et son temps est mesuré à part.

**Pourquoi le broadcast est désactivé** : sur un petit graphe, Catalyst diffuse les rangs à toutes les tâches et
les arêtes ne bougent jamais. Sur Wikipedia les rangs sont trop gros pour cela ; on désactive donc le broadcast
pour que la jointure repose bien sur le co-partitionnement, ce que le sujet demande de prouver.

### Coupure de la lignée

`localCheckpoint(eager=True)` à chaque itération : il exécute l'itération et remplace le plan par un
`Scan ExistingRDD`. Il **conserve le partitionnement** tant que l'AQE n'a pas modifié le plan. Limite : un
`localCheckpoint` stocke sur les exécuteurs et n'est pas tolérant aux pannes ; la perte d'un exécuteur fait échouer
le job. Un checkpoint à chaque itération est plus coûteux qu'un checkpoint tous les 5 itérations, mais plus simple
et sans lignée à rejouer.

### AQE : observation (Spark 4.3.0, mode local, graphe jouet)

| `--aqe` | Exchange par itération | Partitions des rangs après checkpoint |
|---|---|---|
| `off` (défaut) | **1** | 8 (= P) |
| `on` | 2 | **1** : les partitions du shuffle sont fusionnées, le co-partitionnement est perdu |
| `on-nocoalesce` | 2 | 8, mais un Exchange réapparaît côté rangs de la jointure |

Cause interne non étudiée ; observation à **refaire sur le cluster** (`--aqe on`, un seul run suffit).

### Seuil du rapport PPR/PR

On classe par `PPR(p)/PR(p)` parmi les pages avec `PPR(p) ≥ τ = f/N`, `f = 10` par défaut. Justification à
confirmer avec le balayage de `ratio.py` sur Wikipedia (`--sweep 0.1,1,10,100,1000` : pages gardées et part de la
masse PPR). Après 20 itérations, l'erreur de troncature de la puissance itérée est bornée par `2·d²⁰ ≈ 0,078`
en norme L1 : un PPR de l'ordre de `1/N` n'est pas fiable page par page.

## ✅ Validation sur petit graphe (mesurée)

Graphe jouet : 2 939 pages, 12 311 liens, 396 pages sans lien sortant, auto-liens, ids jusqu'à 6·10⁷, titres avec
guillemets et antislash. Spark 4.3.0 en mode local, P = 8, AQE désactivé.

| Contrôle | PR | PPR |
|---|---|---|
| 20 itérations vs implémentation numpy de la même formule (écart max) | 4,4e-16 | 1,7e-16 |
| 200 itérations vs `networkx.pagerank` (convergé, `personalization`) | 9,8e-14 | 6,9e-13 |
| Écart max de la somme des rangs à 1 | 4,4e-15 | 6,7e-16 |
| Exchange par itération (itérations 0, 1, 19) | 1, 1, 1 | 1, 1, 1 |

```bash
python tests/test_small.py        # rejoue ces contrôles (AQE : --aqe off|on|on-nocoalesce)
```

Plan physique d'une itération en régime stationnaire (rangs issus d'un checkpoint), graphe jouet :

```
HashAggregate(keys=[id], functions=[sum(c), max(dang)])
+- Exchange hashpartitioning(id, 8)                      <-- le SEUL Exchange
   +- HashAggregate(keys=[id], functions=[partial_sum(c), partial_max(dang)])
      +- Union
         :- Project [id, rank / deg AS c, 0 AS dang]
         :  +- Generate explode(dsts)
         :     +- Project [deg, dsts, rank]
         :        +- ShuffledHashJoin [src], [id], Inner, BuildRight      <-- pas d'Exchange sous la jointure
         :           :- Filter ... InMemoryTableScan [src, deg, dsts]     (liens persistés)
         :           +- Project [id, rank] <- Filter <- Scan ExistingRDD  (rangs checkpointés)
         +- Project [id, 0.0 AS c, dang] <- Scan ExistingRDD
```

## 🚀 Exécution

Toutes les commandes Google Cloud sont dans **un seul script**, `scripts/gcp.sh`, avec une sous-commande par étape
(la configuration commune est en tête du fichier : région, machine `n2-standard-4`, 96 partitions, 3 répétitions).

```bash
pip install -r requirements.txt
export PROJECT=ID_DU_PROJET BUCKET=pagerank-wiki-TONNOM-12345      # BUCKET unique au monde

bash scripts/gcp.sh setup "LIEN_ZENODO"        # bucket + code + données (une fois)
bash scripts/gcp.sh cluster 2                  # cluster à 2 workers
bash scripts/gcp.sh convert 0.1 data10         # .gz -> parquet, 10 % (jeu complet : convert 1.0 data)

bash scripts/gcp.sh run data10 2n 4            # 3 répétitions x (PR, PPR) ; 4 exécuteurs (2 par worker)
bash scripts/gcp.sh resize 4 && bash scripts/gcp.sh run data10 4n 8
bash scripts/gcp.sh resize 6 && bash scripts/gcp.sh run data10 6n 12

bash scripts/gcp.sh ratio data10 6n 12         # rapport PPR/PR
bash scripts/gcp.sh delete                     # TOUJOURS, dès que les jobs sont finis
bash scripts/gcp.sh fetch data10               # récupère results/ et trace les graphiques
```

Les calculs eux-mêmes se lancent aussi à la main (`spark-submit pyspark_df/pagerank_core.py --mode pr|ppr ...`).

## 📊 Résultats des performances

### 1. Top 20 du PageRank : l'entité au centre de Wikipedia

_À COMPLÉTER (sortie de `results/<label>/pr_<label>_r1.json.d`)._

### 2. Top 20 du PPR depuis Nantes et top 20 du rapport PPR/PR

_À COMPLÉTER (sortie de `ratio.py`). Commenter : pages centrales qui dominent le PPR brut (pays, grandes villes) et
pages propres à Nantes qui remontent avec le rapport._

### 3. Temps d'exécution (3 mesures par configuration)

_À COMPLÉTER : coller `results_full_times.txt`._

| Workers | Calcul | Mesures (s/itération) | Moyenne ± écart-type | CV | Préparation (s) | Accélération | Efficacité |
|---|---|---|---|---|---|---|---|
| 2 | PageRank | | | | | 1,00× | 100 % |
| 4 | PageRank | | | | | | |
| 6 | PageRank | | | | | | |
| 2 | PPR | | | | | 1,00× | 100 % |
| 4 | PPR | | | | | | |
| 6 | PPR | | | | | | |

Temps de conversion du `.gz` (une tâche, indépendant du cluster) : _À COMPLÉTER_.

À commenter :
- la variance entre les 3 mesures est-elle faible ? Sinon : cause probable (première mesure à froid, déversements sur disque) et mesure refaite ?
- l'accélération est-elle proche de l'idéal ? La préparation et le temps par itération n'accélèrent pas pareil : pourquoi ?
- PR et PPR ont-ils des temps proches ? (attendu : oui, la téléportation ne change que la valeur de v, pas le volume de données échangé.)

### 4. Graphiques de performance

![temps par itération](graph1_execution_time.png)
![accélération](graph2_speedup.png)
![passage à l'échelle](graph3_scaling.png)
![préparation](graph4_preparation_time.png)

_À COMPLÉTER après `scripts/gcp.sh fetch` (les images ci-dessus n'existent pas encore)._

### 5. Plan d'exécution d'une itération et lignée

_À COMPLÉTER avec le plan du cluster (`results/<label>/<mode>_<label>_r<k>_plan.txt.d/part-*`, une seule ligne
`Exchange` hors cache) et une capture du Spark UI (onglets Jobs, Stages, SQL)._

### 6. Bonus : 2008

_À COMPLÉTER : mêmes calculs sur l'instantané 2008 (`--target-title Nantes` retrouve l'id dans cet instantané) ;
comparer le centre de Wikipedia et le voisinage de Nantes avec 2018. Comparer les classements, pas les valeurs absolues._

## 📚 Références

Brin & Page 1998 · Page, Brin, Motwani, Winograd 1999 · Haveliwala 2002 · Gleich 2015 · Zaharia et al. 2012 (NSDI) ·
Armbrust et al. 2015 (Spark SQL) · Consonni, Laniado, Montresor 2019 (WikiLinkGraphs).
