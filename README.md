# PageRank et PageRank personnalisé (Nantes) sur Google Cloud Dataproc : PySpark DataFrame

**Projet** : pagerank-wikipedia
**Noms** : Sara Meziane · **URL du dépôt** : https://github.com/SaraMez/PageRank---Large-Scale-Data-Management
**Dataset** : WikiLinkGraphs, Wikipedia EN, 1er mars 2018 (`enwiki.wikilink_graph.2018-03-01.csv.gz`, 2,4 Go compressé)
**Date** : Décembre 2026
**Région GCP** : europe-west1

> **En bref** : le centre de Wikipedia est **United States** (PR = 1,415·10⁻³, plus de 2× le deuxième).
> Sur le graphe complet (163 M de liens), le temps par itération passe de **48,6 s** (2 workers) à **17,4 s**
> (6 workers) : accélération **2,8×** pour un idéal de 3×. PR et PPR ont des temps identiques au bruit près.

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

Résultat de l'échantillon 10 % : **4 622 235 pages** (dont 1 366 593 pages sources) et **16 352 528 liens**.
Il a servi à valider le pipeline sur le cluster (somme des rangs à 1 à 10⁻¹² près, un seul Exchange par itération,
96 partitions conservées après checkpoint) avant de lancer le graphe complet.

### Phase 2 : expériences (3 mesures par configuration)

| Configuration | Calcul | Mesures | Jeu de données | Statut |
|---|---|---|---|---|
| 2 workers | PageRank, PPR | 3 + 3 | 10 %, puis complet | ✅ fait |
| 4 workers | PageRank, PPR | 3 + 3 | 10 %, puis complet | ✅ fait |
| 6 workers | PageRank, PPR | 3 + 3 | 10 %, puis complet | ✅ fait |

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
Disque des workers: 300 Go pd-standard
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

Cause interne non étudiée. Observation faite en local sur le graphe jouet uniquement, **pas refaite sur le
cluster** : les benchmarks ont tous été mesurés avec l'AQE désactivée.

### Seuil du rapport PPR/PR

On classe par `PPR(p)/PR(p)` parmi les pages avec `PPR(p) ≥ τ = f/N`. Référence naturelle : les rangs somment
à 1 sur N pages, donc **1/N est le rang d'une page moyenne**. `PPR(p) ≥ f/N` veut dire « depuis Nantes, p est
visitée au moins f fois plus qu'une page moyenne ». Le balayage mesuré sur le graphe complet (section Résultats 2)
montre ce que chaque facteur garde : f = 1 garde 6,4 % des pages et 93,7 % de la masse PPR, f = 10 garde 1 % des
pages et 78,2 % de la masse. Nous avons retenu **f = 10** (pages nettement plus visitées depuis Nantes que la moyenne).

Le seuil sur le PPR ne suffit pas : le rapport explose pour les pages au **PR minuscule** (presque aucun lien
entrant), voir l'analyse en Résultats 2. `ratio.py --pr-floor 1` ajoute un plancher `PR(p) ≥ 1/N` pour les écarter.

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
bash scripts/gcp.sh convert 0.1 data10         # .gz -> parquet, 10 % (validation)
bash scripts/gcp.sh convert 1.0 data100        # .gz -> parquet, graphe complet (une fois, ~55 min)

bash scripts/gcp.sh run data100 2n 4           # 3 répétitions x (PR, PPR) ; 4 exécuteurs (2 par worker)
bash scripts/gcp.sh resize 4 && bash scripts/gcp.sh run data100 4n 8
bash scripts/gcp.sh resize 6 && bash scripts/gcp.sh run data100 6n 12

bash scripts/gcp.sh ratio data100 2n 4         # rapport PPR/PR (ne dépend pas de la taille du cluster)
bash scripts/gcp.sh delete                     # TOUJOURS, dès que les jobs sont finis
bash scripts/gcp.sh fetch data100              # récupère results/ et trace les graphiques
```

Les calculs eux-mêmes se lancent aussi à la main (`spark-submit pyspark_df/pagerank_core.py --mode pr|ppr ...`).

## 📊 Résultats des performances

Graphe complet : **163 380 007 liens**, N = **13 685 337** pages (sources et cibles de liens).

### 1. Top 20 du PageRank : l'entité au centre de Wikipedia

| # | Page | PR |
|---|---|---|
| 1 | United States | 1,415e-03 |
| 2 | World War II | 6,551e-04 |
| 3 | United Kingdom | 6,188e-04 |
| 4 | Germany | 5,575e-04 |
| 5 | The New York Times | 5,273e-04 |
| 6 | Association football | 5,261e-04 |
| 7 | List of sovereign states | 5,239e-04 |
| 8 | Race and ethnicity in the United States Census | 5,002e-04 |
| 9 | India | 4,917e-04 |
| 10 | Canada | 4,687e-04 |
| 11 | New York City | 4,434e-04 |
| 12 | Animal | 4,123e-04 |
| 13 | Catholic Church | 4,095e-04 |
| 14 | China | 4,064e-04 |
| 15 | Australia | 3,971e-04 |
| 16 | Italy | 3,876e-04 |
| 17 | London | 3,850e-04 |
| 18 | Japan | 3,827e-04 |
| 19 | Russia | 3,798e-04 |
| 20 | England | 3,797e-04 |

**Commentaire.** L'entité au centre de Wikipedia est **United States**, avec un PR 2,2 fois plus grand que celui
du deuxième (World War II). Le reste du classement est fait de pays, de grandes villes (New York, Londres) et
d'un événement historique majeur. Quelques entrées s'expliquent par la structure des articles plutôt que par
l'importance du sujet (hypothèses, non vérifiées page par page) : *The New York Times* est cité comme source dans
d'innombrables références, *Race and ethnicity in the United States Census* est lié depuis les sections
démographiques des articles de villes américaines, et *Animal* depuis les milliers d'articles d'espèces.

### 2. Top 20 du PPR depuis Nantes et top 20 du rapport PPR/PR

**Top 20 PPR**

| # | Page | PPR | PR | PPR/PR |
|---|---|---|---|---|
| 1 | Nantes | 1,522e-01 | 1,082e-05 | 14 066 |
| 2 | Departments of France | 1,909e-03 | 2,035e-04 | 9,4 |
| 3 | Communes of France | 1,691e-03 | 1,936e-04 | 8,7 |
| 4 | Paris | 1,222e-03 | 2,580e-04 | 4,7 |
| 5 | World War II | 1,061e-03 | 6,551e-04 | 1,6 |
| 6 | Loire-Atlantique | 1,047e-03 | 3,423e-06 | 305,8 |
| 7 | Loire | 1,040e-03 | 8,835e-06 | 117,7 |
| 8 | United States | 1,038e-03 | 1,415e-03 | 0,7 |
| 9 | Brittany | 8,418e-04 | 2,270e-05 | 37,1 |
| 10 | Pays de la Loire | 8,362e-04 | 7,271e-06 | 115,0 |
| 11 | Germany | 8,251e-04 | 5,575e-04 | 1,5 |
| 12 | United Kingdom | 8,073e-04 | 6,188e-04 | 1,3 |
| 13 | Communes of the Loire-Atlantique department | 7,648e-04 | 1,187e-06 | 644,4 |
| 14 | Prefectures in France | 7,195e-04 | 1,221e-05 | 58,9 |
| 15 | Italy | 6,887e-04 | 3,876e-04 | 1,8 |
| 16 | Marseille | 6,808e-04 | 3,237e-05 | 21,0 |
| 17 | Latin | 6,648e-04 | 3,098e-04 | 2,1 |
| 18 | Nantes Metropolis | 6,444e-04 | 2,660e-07 | 2 422 |
| 19 | French Revolution | 6,378e-04 | 8,152e-05 | 7,8 |
| 20 | Spain | 5,994e-04 | 3,048e-04 | 2,0 |

**Commentaire.** Nantes concentre 15,2 % de la masse : 0,15 vient de la téléportation (1 − d), le reste de ses
liens entrants et de la masse des pages sans lien sortant, qui revient aussi sur Nantes. Viennent ensuite les
entités administratives et géographiques autour de Nantes (départements, Loire-Atlantique, Loire, Bretagne, Pays
de la Loire, Nantes Métropole). Mais le PPR brut est aussi tiré par la centralité globale : World War II, United
States, Germany, United Kingdom, Italy ont un rapport PPR/PR proche de 1, ils sont là parce qu'ils sont centraux
partout, pas parce qu'ils sont proches de Nantes. D'où le rapport PPR/PR.

**Choix du seuil : balayage mesuré** (N = 13 685 337)

| facteur f | seuil f/N | pages gardées | part de la masse PPR |
|---|---|---|---|
| 0,1 | 7,31e-09 | 3 039 348 | 99,2 % |
| 1 | 7,31e-08 | 876 341 | 93,7 % |
| **10** | **7,31e-07** | **137 653** | **78,2 %** |
| 100 | 7,31e-06 | 12 501 | 53,9 % |
| 1000 | 7,31e-05 | 846 | 35,2 % |

**Top 20 PPR/PR** (PPR ≥ 10/N)

| # | Page | PPR | PR | PPR/PR |
|---|---|---|---|---|
| 1 | Nantes | 1,522e-01 | 1,082e-05 | 14 066 |
| 2 | Ile de Nantes | 2,211e-04 | 2,672e-08 | 8 276 |
| 3 | Brittany (region) | 2,211e-04 | 2,672e-08 | 8 276 |
| 4 | Château des Ducs de Bretagne | 2,211e-04 | 2,672e-08 | 8 276 |
| 5 | West France | 2,212e-04 | 2,817e-08 | 7 851 |
| 6 | Passage Pommeraye | 2,235e-04 | 2,857e-08 | 7 821 |
| 7 | Coupes de France | 2,212e-04 | 2,853e-08 | 7 751 |
| 8 | Palais de la Bourse (Nantes) | 2,358e-04 | 3,139e-08 | 7 513 |
| 9 | Cantons of Nantes | 2,217e-04 | 2,956e-08 | 7 498 |
| 10 | Paul-Louis Rossi | 2,213e-04 | 3,025e-08 | 7 318 |
| 11 | Fouace | 2,212e-04 | 3,108e-08 | 7 118 |
| 12 | Île de Nantes | 4,109e-04 | 6,123e-08 | 6 711 |
| 13 | Tour Bretagne | 2,279e-04 | 3,569e-08 | 6 385 |
| 14 | Johanna Rolland | 2,402e-04 | 3,856e-08 | 6 230 |
| 15 | Order of the Ladies of the Cord | 2,225e-04 | 3,663e-08 | 6 076 |
| 16 | Estuaire (biennale) | 2,235e-04 | 3,681e-08 | 6 070 |
| 17 | A Little Tour in France | 2,213e-04 | 3,697e-08 | 5 986 |
| 18 | Timeline of Nantes | 2,214e-04 | 3,859e-08 | 5 738 |
| 19 | École de design Nantes Atlantique | 2,319e-04 | 4,417e-08 | 5 251 |
| 20 | Piriac-sur-Mer | 2,265e-04 | 4,322e-08 | 5 242 |

**Commentaire.** Les pages mondiales ont disparu : il ne reste que des pages propres à Nantes (Château des Ducs
de Bretagne, Passage Pommeraye, Tour Bretagne, la maire Johanna Rolland, la fouace, l'île de Nantes, Piriac-sur-Mer).
Mais ce classement mesure surtout **quelles pages n'ont que Nantes comme source**. Une page dont l'unique lien
entrant vient de Nantes reçoit `PPR = d·PPR(Nantes)/deg(Nantes)`. Avec PPR = 2,211e-4 on retrouve
deg(Nantes) ≈ 585, et son PR vaut alors `(1−d)/N + d·PR(Nantes)/585 ≈ 1,096e-8 + 1,572e-8 = 2,668e-8`,
contre **2,672e-8** mesuré. C'est pourquoi tant de pages ont un PPR ≈ 2,21e-4 et sont ex æquo (l'ordre des ex
æquo est fixé par un tri secondaire sur le PPR). Des titres comme *Ile de Nantes* (sans accent, à côté de
*Île de Nantes*) ou *Brittany (region)* sont probablement des liens peu utilisés ailleurs.

Le seuil sur le PPR ne filtre pas ces pages : leur PPR est très au-dessus de 10/N, c'est leur **PR** qui est
minuscule, à peine au-dessus du minimum `(1−d)/N`. Le plancher `PR ≥ 1/N` (`ratio.py --pr-floor 1`) les écarte et
garde les pages à la fois propres à Nantes et reliées au reste de Wikipedia.

### 3. Temps d'exécution (3 mesures par configuration, graphe complet)

| Workers | Calcul | Mesures (s/itération) | Moyenne ± écart-type | CV | Préparation (s) | Accélération | Efficacité |
|---|---|---|---|---|---|---|---|
| 2 | PageRank | 48,13 ; 49,02 ; 48,51 | 48,55 ± 0,45 | 0,9 % | 178,0 ± 0,7 | 1,00× | 100 % |
| 4 | PageRank | 26,22 ; 24,51 ; 24,89 | 25,21 ± 0,90 | 3,6 % | 112,7 ± 12,0 | 1,93× | 96 % |
| 6 | PageRank | 18,72 ; 17,14 ; 16,37 | 17,41 ± 1,20 | 6,9 % | 94,3 ± 11,6 | 2,79× | 93 % |
| 2 | PPR | 49,04 ; 49,38 ; 51,01 | 49,81 ± 1,05 | 2,1 % | 188,5 ± 1,9 | 1,00× | 100 % |
| 4 | PPR | 25,61 ; 23,69 ; 23,95 | 24,42 ± 1,04 | 4,3 % | 113,5 ± 1,1 | 2,04× | 102 % |
| 6 | PPR | 17,18 ; 16,40 ; 17,29 | 16,96 ± 0,49 | 2,9 % | 96,5 ± 5,5 | 2,94× | 98 % |

Accélération et efficacité par rapport à 2 workers (idéal : 2× à 4 workers, 3× à 6 workers).
Temps total d'un calcul ≈ préparation + 20 × temps par itération (≈ 19 min à 2 workers, ≈ 7 min à 6 workers).

Conversion du `.gz` vers parquet (une seule tâche de lecture, faite une fois, hors mesures) : **1 828 s** pour la
lecture et l'écriture des liens, puis **1 479 s** pour les titres, soit environ 55 min.

**Commentaires.**
- **Variance** : sur le temps par itération, le CV reste entre 0,9 % et 6,9 %, sous le seuil de 10 %. Deux CV
  dépassent 10 %, sur la **préparation** du PageRank à 4 et 6 workers (10,7 % et 12,3 %). Avec 3 mesures
  l'écart-type est lui-même imprécis ; la préparation inclut la lecture depuis Cloud Storage, plus variable
  que le calcul (cause probable, non mesurée).
- **Passage à l'échelle** : l'accélération est proche de l'idéal (93 à 98 % d'efficacité à 6 workers). Le
  102 % du PPR à 4 workers est dans le bruit (écart-type ≈ 4 % de la moyenne).
- **Comparaison avec 10 %** : sur l'échantillon, l'efficacité à 6 workers n'était que de 83 à 85 %, et une
  itération ne prenait que 10,8 s pour 10× moins de liens (soit 4,5× moins de temps, pas 10×). Sur un petit
  graphe, les coûts fixes par itération (ordonnancement des tâches, checkpoint, calcul de la masse) pèsent plus ;
  sur le graphe complet le calcul domine et se répartit mieux.
- **Préparation** : elle accélère moins que les itérations (1,9× à 6 workers contre 2,8×) : une partie est fixe
  (démarrage, lecture des métadonnées parquet, matérialisation du cache).
- **PR et PPR** ont des temps identiques au bruit près (48,6 s contre 49,8 s à 2 workers), comme attendu : seule la
  valeur du vecteur v change, pas le volume de données échangé.

### 4. Graphiques de performance

![temps par itération](graph1_execution_time.png)

**Graphe 1 : temps par itération.** Les deux courbes descendent presque exactement sur la courbe idéale (temps
divisé par le nombre de workers) : 48,6 s → 25,2 s → 17,4 s pour le PageRank. Les barres d'erreur (écart-type
sur 3 mesures) sont petites devant les écarts entre configurations : la baisse est réelle, pas du bruit. PR et
PPR se superposent : changer le vecteur de téléportation ne change pas le coût d'une itération.

![accélération](graph2_speedup.png)

**Graphe 2 : accélération par rapport à 2 workers.** Avec 2 fois plus de workers, on va 1,9× (PR) à 2,0× (PPR)
plus vite ; avec 3 fois plus, 2,8× à 2,9×. Les points restent très proches de la diagonale idéale. Le petit
décrochage à 6 workers s'explique plausiblement par les coûts fixes de chaque itération (ordonnancement des
tâches, checkpoint, calcul de la masse D), qui ne diminuent pas avec le nombre de nœuds : hypothèse, non profilée.

![passage à l'échelle](graph3_scaling.png)

**Graphe 3 : efficacité** (accélération obtenue / accélération idéale). Elle reste au-dessus de **93 %** dans toutes
les configurations : chaque worker ajouté est presque entièrement utilisé. Le point du PPR à 4 workers au-dessus
de 100 % est dans le bruit de mesure (écart-type ≈ 4 % de la moyenne), pas une accélération « super-linéaire ».

![préparation](graph4_preparation_time.png)

**Graphe 4 : préparation** (lecture du parquet, construction des listes de liens, mise en cache, rangs initiaux).
Elle passe de 178 s à 94 s (PR), soit 1,9× seulement avec 3 fois plus de workers : elle accélère moins bien que
les itérations, car une partie est fixe (démarrage, lecture des métadonnées, matérialisation du cache). C'est
aussi là que la variance est la plus forte (CV de 10,7 % et 12,3 % pour le PR à 4 et 6 workers), probablement à
cause de la lecture depuis Cloud Storage.

![temps total](graph5_total_time.png)

**Graphe 5 : temps total d'un calcul** (préparation + 20 itérations, calculé à partir des moyennes). Un PageRank
complet sur Wikipédia passe de **19,1 min** (2 workers) à **10,3 min** (4) puis **7,4 min** (6), soit 2,6× plus vite ;
PPR : 19,7 → 10,0 → 7,3 min (2,7×). Le total accélère un peu moins que les itérations seules, car la part de la
préparation (partie claire des barres) augmente quand le cluster grossit : de 15 % à 2 workers à 21 % à 6 workers.

### 5. Plan d'exécution d'une itération et lignée

Plan physique d'une itération mesuré **sur le cluster** (96 partitions, AQE désactivé), identique aux itérations
0, 1 et 19. Les plans de chaque run sont dans `results/<label>/<mode>_<label>_r<k>_plan.txt.d/`.

```
*(6) HashAggregate(keys=[id], functions=[sum(c), max(dang)])
+- Exchange hashpartitioning(id, 96), ENSURE_REQUIREMENTS            <-- le SEUL Exchange
   +- *(5) HashAggregate(keys=[id], functions=[partial_sum(c), partial_max(dang)])
      +- Union
         :- *(3) Project [id, (rank / cast(deg as double)) AS c, 0 AS dang]
         :  +- *(3) Generate explode(dsts), [deg, rank], false, [id]
         :     +- *(3) Project [deg, dsts, rank]
         :        +- *(3) ShuffledHashJoin [src], [id], Inner, BuildRight   <-- jointure SANS Exchange
         :           :- *(1) Filter (isnotnull(src) AND (size(dsts) > 0))
         :           :  +- InMemoryTableScan [src, deg, dsts]               (liens persistés, partitionnés par src)
         :           +- *(2) Project [id, rank]
         :              +- *(2) Filter isnotnull(id)
         :                 +- *(2) Scan ExistingRDD[id, rank, dang]          (rangs checkpointés, partitionnés par id)
         +- *(4) Project [id, 0.0 AS c, dang]
            +- *(4) Scan ExistingRDD[id, rank, dang]
```

- **Pas de shuffle sur la jointure** : les liens (`groupBy(src)`, persistés) et les rangs (sortie du `groupBy(id)`
  précédent) sont tous deux en `HashPartitioning(clé, 96)`. Le seul Exchange est le regroupement des
  contributions par page de destination.
- **Lignée** : `localCheckpoint(eager=True)` à chaque itération remplace le plan par `Scan ExistingRDD` : le plan
  ne s'allonge pas (il est le même à l'itération 19 qu'à l'itération 1) et le partitionnement est conservé
  (96 partitions après chaque checkpoint, vérifié dans chaque run).
- **Vérifié sur les 18 runs du graphe complet** (`results/<label>/*.json.d`) : 20 itérations, **1 Exchange** à
  chaque itération contrôlée, **96 partitions** après checkpoint, et somme des rangs égale à 1 à **4,2·10⁻¹²** près
  (PR) et **10⁻¹⁴** près (PPR).

### Difficultés rencontrées

- **Téléchargement** du `.gz` (2,2 Go) interrompu plusieurs fois : téléchargement reprenable (`curl -C -`).
- **Droits IAM** : le compte de service Compute par défaut doit avoir le rôle Dataproc Worker.
- **Échec en fin de job sur le graphe complet** : après les 20 itérations, l'étape du top 20 (jointure avec toute
  la table des titres) a fait tuer les exécuteurs (`Exit code 143`). Comme `localCheckpoint` n'est pas tolérant
  aux pannes, tout le job échouait. Correction : les mesures sont écrites **avant** cette étape, et les titres ne
  sont cherchés que pour les 20 ids retenus.

### 6. Bonus : 2008

Non réalisé.

## ⚠️ Limites

- **Seuil PPR/PR** : le top 20 publié utilise PPR ≥ 10/N sans plancher sur le PR ; il est dominé par des pages
  n'ayant que Nantes comme source (analyse en Résultats 2). Le classement avec plancher PR ≥ 1/N
  (`ratio.py --pr-floor 1`) n'a pas été calculé sur le graphe complet.
- **3 mesures par configuration** : l'écart-type sur 3 valeurs est lui-même imprécis ; les CV donnent un ordre
  de grandeur de la variabilité, pas une garantie.
- **Causes du passage à l'échelle** : les explications (coûts fixes par itération, lecture depuis Cloud Storage)
  sont des hypothèses ; nous n'avons pas profilé les stages.
- **AQE** : comportement observé seulement en local sur un graphe jouet.
- **`localCheckpoint`** n'est pas tolérant aux pannes : la perte d'un exécuteur fait échouer tout le job (vécu
  sur le graphe complet, voir Difficultés).
- **Bonus 2008** non réalisé.

## 📚 Références

Brin & Page 1998 · Page, Brin, Motwani, Winograd 1999 · Haveliwala 2002 · Gleich 2015 · Zaharia et al. 2012 (NSDI) ·
Armbrust et al. 2015 (Spark SQL) · Consonni, Laniado, Montresor 2019 (WikiLinkGraphs).
