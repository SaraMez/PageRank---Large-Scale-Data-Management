# PageRank et PageRank personnalisé (Nantes) sur Google Cloud Dataproc : PySpark DataFrame

**Projet** : pagerank-wikipedia
**Nom** : Sara Meziane
**Dépôt** : https://github.com/SaraMez/PageRank---Large-Scale-Data-Management
**Dataset** : WikiLinkGraphs, Wikipedia EN, 1er mars 2018 (`enwiki.wikilink_graph.2018-03-01.csv.gz`, 2,4 Go compressé)
**Date** : Décembre 2026
**Région GCP** : europe-west1

## Objectif du projet

Deux calculs sur le graphe des liens de Wikipedia, en **PySpark DataFrame** (ni RDD, ni GraphFrames) :

- **PageRank** classique : quelle est l'entité au centre de Wikipedia ?
- **PageRank personnalisé (PPR) depuis `Nantes`** (id 67453) : à quoi ressemble Wikipedia vu depuis Nantes ?

Puis une expérience : si le cluster grossit (2, 4, 6 workers, mêmes machines), le calcul va-t-il plus vite, et de combien ?

## Structure du dépôt

| Élément | Rôle |
|---|---|
| `pyspark_df/convert.py` | conversion du fichier `.csv.gz` en parquet (`links`, `titles`), échantillonnage optionnel |
| `pyspark_df/pagerank_core.py` | calcul du PR et du PPR, enregistrement des temps et des plans d'exécution |
| `pyspark_df/ratio.py` | classement par rapport PPR/PR et étude du seuil |
| `scripts/gcp.sh` | toutes les commandes Google Cloud en un script : `setup`, `cluster`, `convert`, `run` (3 répétitions), `resize`, `ratio`, `fetch`, `delete` |
| `create_individual_graphs.py` | moyenne, écart-type et coefficient de variation sur les 3 mesures ; graphiques 1 à 4 et `results_full_times.txt` |
| `tests/test_small.py` | comparaison avec numpy et networkx sur un petit graphe |
| `results/` | JSON de mesures et plans d'exécution de chaque run |

Le graphique 5 (temps total) additionne la préparation et les 20 itérations à partir des mêmes moyennes.

## Méthodologie

### Algorithme

À chaque itération, pour chaque page p, avec d = 0,85 :

```
r(p) <- (1 - d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
```

- `D` est la somme des rangs des pages sans lien sortant. Elle est redistribuée selon v, donc aucun rang n'est perdu.
- **PageRank** : v(p) = 1/N pour toutes les pages (N = pages sources et cibles). **PPR** : v(Nantes) = 1, v = 0 ailleurs.
- Les rangs partent de r₀ = v et on fait **20 itérations**. La somme des rangs doit rester égale à 1 : elle est
  vérifiée à chaque itération.

### Phase 1 : validation sur 10 % des données

Avant de lancer le graphe complet, nous avons travaillé sur un échantillon de 10 %. Pour ne pas fausser les degrés
sortants, l'échantillon ne tire pas des lignes au hasard : `convert.py --fraction 0.1` garde 10 % des pages sources
(choisies par hachage de leur id) avec **toutes** leurs listes de liens, plus la page Nantes.

L'échantillon contient **4 622 235 pages** (dont 1 366 593 pages sources) et **16 352 528 liens**. Il a servi à
vérifier sur le cluster que la somme des rangs restait à 1, qu'il n'y avait qu'un seul shuffle par itération et que le
partitionnement était conservé, avant de dépenser du temps de calcul sur le graphe entier. **Les mesures présentées
dans les résultats portent uniquement sur le graphe complet.**

### Phase 2 : mesures sur le graphe complet (3 mesures par configuration)

| Configuration | Calculs | Mesures | Jeu de données |
|---|---|---|---|
| 2 workers | PageRank, PPR | 3 + 3 | graphe complet |
| 4 workers | PageRank, PPR | 3 + 3 | graphe complet |
| 6 workers | PageRank, PPR | 3 + 3 | graphe complet |

Soit 18 exécutions au total. Chaque mesure est faite dans une application Spark neuve (`--run 1`, `2`, `3`). On
enregistre séparément la **préparation** (lecture du parquet, construction des listes de liens, partitionnement, rangs
initiaux) et le **temps moyen d'une itération** (sur les 20 itérations). `create_individual_graphs.py` calcule la
moyenne, l'écart-type et le **coefficient de variation** (CV = écart-type / moyenne), et signale les mesures dont le
CV dépasse 10 %.

## Configuration technique

### Infrastructure GCP

```bash
# Configuration Dataproc (scripts/gcp.sh cluster)
Machine Type: n2-standard-4 (4 vCPU, 16 Go RAM), identique pour le maître et tous les workers
Master: 1 node
Workers: 2, 4, 6 (cluster agrandi avec scripts/gcp.sh resize : mêmes machines)
Région: europe-west1
Zone: europe-west1-b
Image: Dataproc 2.2 (Debian 12)
Disque: 100 Go par worker, 50 Go pour le maître
Garde-fous budget: --max-idle=60m --max-age=10h (suppression automatique du cluster)
```

### Paramètres Spark

Chaque worker accueille deux exécuteurs de 2 cœurs (4 Go de mémoire et 1 Go de marge), soit 4, 8 puis 12 exécuteurs.
L'allocation dynamique est désactivée pour que le nombre d'exécuteurs soit le même d'une mesure à l'autre.

```bash
# Paramètres communs (identiques pour 2, 4 et 6 workers)
spark.executor.cores = 2                  # 2 exécuteurs par worker
spark.executor.memory = 4g
spark.executor.memoryOverhead = 1g
spark.executor.instances = 4 | 8 | 12     # 2 par worker
spark.dynamicAllocation.enabled = false   # nombre d'exécuteurs fixe : mesures comparables, localCheckpoint sûr
spark.sql.shuffle.partitions = 96         # nombre de partitions, identique partout (voir ci-dessous)
spark.sql.autoBroadcastJoinThreshold = -1 # pas de broadcast : la jointure repose sur le co-partitionnement
spark.sql.adaptive.enabled = false        # AQE désactivée (voir plus bas)
spark.sql.optimizer.runtime.bloomFilter.enabled = false
```

### Pourquoi 96 partitions

Une partition est un morceau des données traité par une tâche. Le nombre de partitions décide donc du nombre de
tâches par étape, et de leur répartition sur les cœurs. Nous l'avons fixé à **96** pour trois raisons.

1. **Des vagues de tâches équilibrées.** Les exécuteurs disposent de 8 cœurs à 2 workers, 16 à 4 workers et 24 à
   6 workers. 96 est divisible par 8, 16 et 24 : chaque étape se fait en exactement 12, 6 ou 4 vagues de tâches, et
   tous les cœurs travaillent jusqu'à la dernière vague. Avec la valeur par défaut de Spark (200), qui n'est divisible ni
   par 16 ni par 24, la dernière vague serait incomplète et une partie des cœurs attendrait sans rien faire.
2. **Des partitions de taille raisonnable.** Avec 163 millions de liens, chaque partition contient environ
   1,7 million de liens, ce qui tient dans la mémoire d'un exécuteur sans créer une multitude de petites tâches dont
   le coût de lancement dominerait.
3. **La même valeur partout.** Le co-partitionnement expliqué ci-dessous ne fonctionne que si la table des liens et la
   table des rangs ont **exactement le même nombre de partitions**. Fixer `spark.sql.shuffle.partitions = 96` pour
   toutes les étapes le garantit. Garder 96 dans les trois configurations rend aussi les plans et les mesures
   comparables : seul le nombre de machines change.

La conversion (`convert.py`) écrit d'ailleurs le parquet en 96 fichiers, avec `repartition(96)`.

### Lecture du fichier compressé `.gz`

Un fichier `.gz` n'est pas découpable : pour lire la fin, il faut décompresser tout ce qui précède. Spark le lit donc
avec **une seule tâche**, quelle que soit la taille du cluster. Nous avons fait une **conversion unique** :
`convert.py` lit le `.gz`, répartit aussitôt les lignes en 96 partitions avec `repartition(96)` et écrit le résultat
en parquet. La lecture sur un seul cœur n'est payée qu'**une fois**, en dehors des mesures. Tous les calculs partent
ensuite du parquet, qui se lit en parallèle.

### Éviter le shuffle de la jointure par le partitionnement

**Le problème.** Une itération doit joindre la table des liens (qui pointe vers qui) avec la table des rangs (le rang
actuel de chaque page), sur l'identifiant de la page source. Pour joindre deux tables, Spark doit placer les lignes
qui ont la même clé dans la même partition. Par défaut, il redistribue donc les **deux** tables par le réseau avant la
jointure : c'est un *shuffle*, qui apparaît comme un `Exchange` dans le plan. Avec ensuite le regroupement des
contributions par page de destination, une itération ferait **trois** shuffles, et la table des liens, la plus
grosse, serait renvoyée sur le réseau vingt fois.

**L'idée.** Si les deux tables sont **déjà** partitionnées de la même manière sur la clé de jointure, la ligne de la
page k se trouve dans la même partition (numéro hash(k) mod 96) des deux côtés. Spark joint alors la partition i des
liens avec la partition i des rangs, sans rien redistribuer : la jointure devient une opération locale.

**Comment nous l'obtenons sans `partitionBy`.** Les DataFrames n'ont pas de `partitionBy` comme les RDD, mais une
agrégation laisse ses résultats partitionnés par hachage de la clé de regroupement, en `spark.sql.shuffle.partitions`
partitions.

- `links (src, deg, dsts)` : construit **une fois** par `groupBy(src)` + `collect_set(dst)`, puis mis en cache
  (`MEMORY_AND_DISK`). Il est partitionné par `hash(src)` en 96 partitions et ne bouge plus.
- `ranks (id, rank, dang)` : à chaque itération, c'est la sortie du `groupBy(id)` de l'itération précédente. Il est
  partitionné par `hash(id)` en 96 partitions.
- La jointure se fait sur `src = id` : même fonction de hachage, même nombre de partitions. Spark constate que les
  deux côtés satisfont déjà la distribution demandée et **n'insère aucun `Exchange`**.

**Ce qui reste.** Le seul shuffle d'une itération est le `groupBy(id)` qui additionne les contributions reçues par
chaque page de destination. Il est indispensable, puisque les contributions d'une page viennent de partout. Et il
produit directement les nouveaux rangs, déjà partitionnés par `hash(id)` en 96 partitions, prêts pour la jointure de
l'itération suivante.

Une itération complète enchaîne donc : jointure locale `links ⋈ ranks`, `explode(dsts)`, contribution `rank/deg`,
union avec une contribution nulle pour chaque page (pour garder les pages sans lien entrant), puis `groupBy(id)`, le
seul `Exchange`. La masse `D` et la somme des rangs sont calculées après chaque itération par une petite agrégation à
part (un nombre renvoyé au driver), qui ne fait pas partie du plan de l'itération et dont le temps est mesuré séparément.

Deux réglages sont nécessaires pour que cela tienne :

- **Broadcast désactivé.** Sur un petit graphe, Spark choisirait d'envoyer la table des rangs en entier à chaque tâche
  (broadcast). La jointure ne dépendrait plus du partitionnement, et on ne pourrait pas montrer le co-partitionnement
  demandé par le sujet. Sur Wikipedia, les rangs sont de toute façon trop gros pour être diffusés.
- **AQE désactivée.** L'exécution adaptative peut fusionner des partitions en cours de route, ce qui désaligne les
  deux tables et fait réapparaître un shuffle (voir l'observation plus bas).

### Coupure de la lignée

Sans précaution, le plan d'une itération contient celui de toutes les itérations précédentes et grossit à chaque tour.
Nous appelons `localCheckpoint(eager=True)` à la fin de chaque itération : les rangs sont calculés, stockés sur les
exécuteurs, et le plan repart d'un simple `Scan ExistingRDD`. Le checkpoint **conserve le partitionnement**
(96 partitions, vérifié à chaque exécution), tant que l'AQE ne modifie pas le plan. Sa limite : les données ne sont pas
répliquées, donc la perte d'un exécuteur fait échouer tout le calcul. Un checkpoint à chaque itération coûte un peu
plus qu'un checkpoint toutes les 5 itérations, mais reste plus simple et n'oblige jamais à rejouer une lignée.

### AQE : observation (Spark 4.3.0, mode local, graphe jouet)

| `--aqe` | Exchange par itération | Partitions des rangs après checkpoint |
|---|---|---|
| `off` (défaut) | **1** | 8 (= nombre de partitions choisi) |
| `on` | 2 | **1** : les partitions sont fusionnées, le co-partitionnement est perdu |
| `on-nocoalesce` | 2 | 8, mais un Exchange réapparaît côté rangs de la jointure |

Nous n'avons pas étudié la cause interne. Cette observation a été faite en local sur le graphe jouet seulement, et pas
refaite sur le cluster : toutes les mesures ont été faites avec l'AQE désactivée.

## Validation sur petit graphe

Graphe jouet : 2 939 pages, 12 311 liens, 396 pages sans lien sortant, liens d'une page vers elle-même, identifiants
jusqu'à 6·10⁷, titres avec guillemets et antislash. Spark 4.3.0 en mode local, 8 partitions, AQE désactivée.

| Contrôle | PR | PPR |
|---|---|---|
| 20 itérations contre une implémentation numpy de la même formule (écart max) | 4,4e-16 | 1,7e-16 |
| 200 itérations contre `networkx.pagerank` (convergé, avec `personalization`) | 9,8e-14 | 6,9e-13 |
| Écart max de la somme des rangs à 1 | 4,4e-15 | 6,7e-16 |
| Exchange par itération (itérations 0, 1 et 19) | 1, 1, 1 | 1, 1, 1 |

```bash
python tests/test_small.py        # rejoue ces contrôles (AQE : --aqe off|on|on-nocoalesce)
```

Les écarts sont au niveau de l'arrondi des nombres flottants : l'implémentation calcule bien la formule demandée.

## Exécution

Toutes les commandes Google Cloud sont dans **un seul script**, `scripts/gcp.sh`, avec une sous-commande par étape. La
configuration commune (région, machine `n2-standard-4`, 96 partitions, 3 répétitions) est en tête du fichier.

```bash
pip install -r requirements.txt
export PROJECT=ID_DU_PROJET BUCKET=NOM_DU_BUCKET    # le nom du bucket doit être unique

bash scripts/gcp.sh setup "LIEN_ZENODO"        # bucket, code et données (une fois)
bash scripts/gcp.sh cluster 2                  # cluster à 2 workers
bash scripts/gcp.sh convert 0.1 data10         # .gz -> parquet, 10 % (validation)
bash scripts/gcp.sh convert 1.0 data100        # .gz -> parquet, graphe complet (une fois, ~55 min)

bash scripts/gcp.sh run data100 2n 4           # 3 répétitions x (PR, PPR) ; 4 exécuteurs (2 par worker)
bash scripts/gcp.sh resize 4 && bash scripts/gcp.sh run data100 4n 8
bash scripts/gcp.sh resize 6 && bash scripts/gcp.sh run data100 6n 12

bash scripts/gcp.sh ratio data100 2n 4         # rapport PPR/PR, une seule fois (il relit les rangs déjà calculés)
bash scripts/gcp.sh delete                     # toujours, dès que les calculs sont finis
bash scripts/gcp.sh fetch data100              # récupère results/ et trace les graphiques
```

Les calculs peuvent aussi se lancer à la main : `spark-submit pyspark_df/pagerank_core.py --mode pr|ppr ...`.

## Résultats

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

**Commentaire.** United States arrive nettement en tête, avec un rang 2,2 fois plus élevé que celui de World War II,
deuxième. On trouve ensuite surtout des pays et de grandes villes, ce qui n'est pas surprenant : ce sont des pages vers
lesquelles renvoient énormément d'articles, qu'il s'agisse de biographies, de lieux ou d'événements. Certaines entrées
doivent plutôt leur place à la façon dont les articles sont rédigés qu'à l'importance de leur sujet. The New York Times
est très souvent cité dans les références, la page sur le recensement américain est probablement liée depuis la
section démographique de chaque article de ville des États-Unis, et Animal depuis les milliers d'articles sur des
espèces. Ce sont des hypothèses, que nous n'avons pas vérifiées page par page.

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

**Commentaire.** Nantes garde à elle seule 15,2 % de la masse. C'est attendu : à chaque itération, 15 % de la masse
(la part 1 - d) revient à Nantes par téléportation, auxquels s'ajoutent ses liens entrants et la masse des pages sans
lien sortant, elle aussi renvoyée vers Nantes. Viennent ensuite les entités administratives et géographiques qui
entourent la ville : départements et communes de France, Loire-Atlantique, la Loire, la Bretagne, les Pays de la Loire,
Nantes Métropole. Mais on retrouve aussi dans ce classement World War II, United States, Germany ou United Kingdom.
Leur rapport PPR/PR est proche de 1 : ils ne sont pas particulièrement proches de Nantes, ils sont simplement centraux
partout. Le PPR seul mélange donc la proximité avec Nantes et la centralité générale, ce qui justifie de regarder le
rapport PPR/PR.

**Choix du seuil**

Pour ce classement, il faut écarter les pages presque jamais atteintes depuis Nantes, dont le rapport n'a pas de sens.
Nous gardons les pages dont le PPR dépasse **f/N**. La valeur **1/N** sert de repère, car c'est le rang d'une page
moyenne (les rangs somment à 1 sur N pages) : demander **PPR ≥ f/N** revient à garder les pages que l'on visite au
moins f fois plus qu'une page moyenne en partant de Nantes. Le tableau suivant montre l'effet du facteur f
(N = 13 685 337) :

| Facteur f | Seuil f/N | Pages gardées | Part de la masse PPR |
|---|---|---|---|
| 0,1 | 7,31e-09 | 3 039 348 | 99,2 % |
| 1 | 7,31e-08 | 876 341 | 93,7 % |
| **10** | **7,31e-07** | **137 653** | **78,2 %** |
| 100 | 7,31e-06 | 12 501 | 53,9 % |
| 1000 | 7,31e-05 | 846 | 35,2 % |

Nous avons retenu **f = 10**, qui garde un peu plus de **1 %** des pages et près de **80 %** de la masse. Voici le
classement obtenu :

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

**Commentaire.** Les grandes pages mondiales ont disparu et il ne reste que des pages nantaises : le château des ducs
de Bretagne, le passage Pommeraye, la tour Bretagne, la maire Johanna Rolland, la fouace, l'île de Nantes,
Piriac-sur-Mer. Le résultat paraît donc bon, mais en regardant les valeurs de plus près, on s'aperçoit que beaucoup
de pages ont exactement le même PPR, autour de 2,21e-4, et sont à égalité.

L'explication est simple. Une page dont le seul lien entrant vient de Nantes reçoit, à chaque itération, la part
d × PPR(Nantes) / deg(Nantes) du PPR de Nantes. Avec un PPR de 2,211e-4, on en déduit que Nantes a environ 585 liens
sortants. Le PR d'une telle page vaut alors (1 - d)/N + d × PR(Nantes)/585, soit 1,096e-8 + 1,572e-8 = 2,668e-8, alors
que nous mesurons 2,672e-8. Les premières pages du classement sont donc, à peu de chose près, des pages qui n'ont que
Nantes comme source. Certains titres le confirment : « Ile de Nantes » sans accent existe à côté de « Île de Nantes »,
ce qui ressemble à une variante d'orthographe que seul l'article sur Nantes utilise.

Le seuil sur le PPR ne peut pas écarter ces pages, car leur PPR est élevé ; c'est leur PR, presque au minimum possible,
qui fait exploser le rapport. Un plancher sur le PR (par exemple PR ≥ 1/N) les retirerait et donnerait un classement de
pages à la fois liées à Nantes et reliées au reste de Wikipédia. Le script le permet (`ratio.py --pr-floor 1`), mais
**ce classement corrigé n'a pas été calculé sur le graphe complet**.

### 3. Temps d'exécution (3 mesures par configuration, graphe complet)

| Workers | Calcul | Mesures (s/itération) | Moyenne ± écart-type | CV | Préparation (s) | Accélération | Efficacité |
|---|---|---|---|---|---|---|---|
| 2 | PageRank | 48,13 ; 49,02 ; 48,51 | 48,55 ± 0,45 | 0,9 % | 178,0 ± 0,7 | 1,00× | 100 % |
| 4 | PageRank | 26,22 ; 24,51 ; 24,89 | 25,21 ± 0,90 | 3,6 % | 112,7 ± 12,0 | 1,93× | 96 % |
| 6 | PageRank | 18,72 ; 17,14 ; 16,37 | 17,41 ± 1,20 | 6,9 % | 94,3 ± 11,6 | 2,79× | 93 % |
| 2 | PPR | 49,04 ; 49,38 ; 51,01 | 49,81 ± 1,05 | 2,1 % | 188,5 ± 1,9 | 1,00× | 100 % |
| 4 | PPR | 25,61 ; 23,69 ; 23,95 | 24,42 ± 1,04 | 4,3 % | 113,5 ± 1,1 | 2,04× | 102 % |
| 6 | PPR | 17,18 ; 16,40 ; 17,29 | 16,96 ± 0,49 | 2,9 % | 96,5 ± 5,5 | 2,94× | 98 % |

L'accélération est calculée par rapport à 2 workers ; l'idéal serait 2× avec 4 workers et 3× avec 6 workers.
L'efficacité est le rapport entre l'accélération obtenue et cette valeur idéale.

La conversion du `.gz` en parquet (une seule tâche de lecture, faite une fois, hors mesures) a pris **1 828 s** pour la
lecture et l'écriture des liens, puis **1 479 s** pour les titres, soit environ 55 minutes.

**Commentaires.**

Les mesures sont stables : sur le temps par itération, le coefficient de variation reste entre 0,9 % et 6,9 %. Seule la
préparation du PageRank à 4 et 6 workers dépasse 10 % (10,7 % et 12,3 %). La préparation lit les données depuis Cloud
Storage, ce qui varie davantage d'une exécution à l'autre que le calcul lui-même ; c'est l'explication la plus
probable, mais nous ne l'avons pas vérifiée. Il faut aussi garder en tête qu'un écart-type calculé sur trois valeurs
reste approximatif.

Le gain obtenu en ajoutant des machines est très proche de l'idéal : l'efficacité ne descend jamais sous 93 %. Les
102 % du PPR à 4 workers ne veulent pas dire que l'on fait mieux que l'idéal ; l'écart reste dans le bruit des mesures.
Sur l'échantillon de 10 %, l'efficacité à 6 workers n'était que de 83 à 85 %. Sur un petit graphe, chaque itération a
des coûts fixes (lancement des tâches, checkpoint, calcul de la masse D) qui pèsent lourd face à un calcul court ; sur
le graphe complet, le calcul domine et se répartit mieux. On le voit aussi au fait qu'avec dix fois plus de liens, une
itération ne prend que 4,5 fois plus de temps (48,6 s contre 10,8 s).

La préparation accélère moins que les itérations (1,9× à 6 workers contre 2,8×), car une partie de son temps ne dépend
pas du nombre de machines (démarrage, lecture des métadonnées du parquet, mise en cache).

Comme le laissait prévoir le cours, PageRank et PPR prennent le même temps, aux variations de mesure près (48,6 s et
49,8 s par itération avec 2 workers). Les deux calculs manipulent exactement les mêmes données ; seule change la valeur
du vecteur de téléportation.

### 4. Graphiques de performance

![temps par itération](graph1_execution_time.png)

**Graphe 1 : temps par itération.** Le temps par itération suit de près la courbe idéale, où il serait divisé par le
nombre de workers : pour le PageRank, on passe de 48,6 s à 25,2 s puis 17,4 s. Les barres d'erreur sont petites devant
les écarts entre configurations, la baisse ne vient donc pas du hasard des mesures. Les courbes du PR et du PPR sont
presque confondues.

![accélération](graph2_speedup.png)

**Graphe 2 : accélération par rapport à 2 workers.** En doublant le nombre de workers, on va 1,9 fois (PR) à 2 fois
(PPR) plus vite ; en le triplant, 2,8 à 2,9 fois plus vite. Les points restent collés à la droite idéale. Le léger écart
à 6 workers s'explique sans doute par les coûts fixes de chaque itération, qui ne diminuent pas quand on ajoute des
machines ; nous ne l'avons pas mesuré en détail.

![efficacité](graph3_scaling.png)

**Graphe 3 : efficacité.** L'efficacité reste au-dessus de 93 % dans toutes les configurations : chaque worker ajouté
est presque entièrement utilisé. Le point du PPR au-dessus de 100 % à 4 workers vient des variations de mesure.

![préparation](graph4_preparation_time.png)

**Graphe 4 : préparation** (lecture du parquet, construction des listes de liens, mise en cache, rangs initiaux). La
préparation passe de 178 s à 94 s pour le PageRank, soit seulement 1,9 fois plus vite avec trois fois plus de workers.
Elle profite moins de l'ajout de machines que les itérations, parce qu'une partie de son temps ne dépend pas de leur
nombre. C'est aussi la mesure la plus dispersée.

![temps total](graph5_total_time.png)

**Graphe 5 : temps total d'un calcul** (préparation + 20 itérations). Un PageRank complet sur Wikipédia prend environ
19 minutes avec 2 workers, 10 minutes avec 4 et 7,4 minutes avec 6, soit 2,6 fois moins (2,7 pour le PPR). Ces totaux
sont calculés à partir des moyennes, et non mesurés de bout en bout. Le gain total est un peu plus faible que sur les
itérations seules, car la préparation, qui accélère moins, représente une part croissante du temps : 15 % avec
2 workers, 21 % avec 6.

### 5. Plan d'exécution d'une itération (`explain`)

**Comment le plan est obtenu.** À chaque itération contrôlée (itérations 0, 1 et la dernière), le programme appelle
`explain()` sur le DataFrame de l'itération, juste avant de l'exécuter. `explain()` affiche le **plan physique** :
les opérateurs que Spark va réellement lancer (jointure, agrégations, échanges entre machines). Comme l'AQE est
désactivée, Spark ne modifie pas ce plan pendant l'exécution : **le plan affiché est celui qui est exécuté**. La
construction de la table des liens, faite une seule fois puis mise en cache, est repliée dans le texte pour ne montrer
que ce qui s'exécute à chaque itération. Les plans de toutes les exécutions sont conservés dans
`results/<label>/<mode>_<label>_r<k>_plan.txt.d/`.

Voici le plan physique d'une itération enregistré sur le cluster (96 partitions, AQE désactivée). Il est identique aux
itérations 0, 1 et 19.

```
*(6) HashAggregate(keys=[id], functions=[sum(c), max(dang)])
+- Exchange hashpartitioning(id, 96), ENSURE_REQUIREMENTS            <-- le SEUL Exchange (shuffle)
   +- *(5) HashAggregate(keys=[id], functions=[partial_sum(c), partial_max(dang)])
      +- Union
         :- *(3) Project [id, (rank / cast(deg as double)) AS c, 0 AS dang]
         :  +- *(3) Generate explode(dsts), [deg, rank], false, [id]
         :     +- *(3) Project [deg, dsts, rank]
         :        +- *(3) ShuffledHashJoin [src], [id], Inner, BuildRight   <-- jointure SANS Exchange
         :           :- *(1) Filter (isnotnull(src) AND (size(dsts) > 0))
         :           :  +- InMemoryTableScan [src, deg, dsts]               (liens en cache, partitionnés par src)
         :           +- *(2) Project [id, rank]
         :              +- *(2) Filter isnotnull(id)
         :                 +- *(2) Scan ExistingRDD[id, rank, dang]          (rangs du checkpoint, partitionnés par id)
         +- *(4) Project [id, 0.0 AS c, dang]
            +- *(4) Scan ExistingRDD[id, rank, dang]
```

**Lecture du plan, de bas en haut.**

1. `InMemoryTableScan [src, deg, dsts]` : lecture de la table des liens **depuis le cache**. Elle n'est pas
   recalculée à chaque itération et reste partitionnée par `src` en 96 partitions.
2. `Scan ExistingRDD[id, rank, dang]` : lecture des rangs **issus du checkpoint** de l'itération précédente,
   partitionnés par `id` en 96 partitions. Grâce au checkpoint, le plan ne contient pas l'historique des itérations
   précédentes et garde la même taille de la première à la dernière itération.
3. `ShuffledHashJoin [src], [id]` : la jointure des liens avec les rangs. Malgré son nom, **aucun `Exchange` n'apparaît
   sous elle** : Spark a constaté que les deux côtés étaient déjà répartis par la même fonction de hachage en 96
   partitions, et joint chaque partition des liens avec la partition correspondante des rangs, sans transfert réseau.
   C'est la preuve que le co-partitionnement fonctionne.
4. `Generate explode(dsts)` puis `Project [... rank / deg AS c ...]` : chaque page envoie sa contribution `rank/deg`
   à chacune de ses pages cibles.
5. `Union` avec `Project [id, 0.0 AS c, dang]` : ajout d'une contribution nulle pour chaque page, afin que les pages
   sans lien entrant restent dans le résultat.
6. `HashAggregate(partial_sum)` : une première somme **locale** dans chaque partition, qui réduit le volume avant
   l'échange.
7. `Exchange hashpartitioning(id, 96)` : **le seul shuffle** de l'itération. Les contributions sont redistribuées
   selon la page de destination, ce qui est inévitable puisqu'une page reçoit des contributions de partout. Il produit
   des données partitionnées par `id` en 96 partitions, exactement ce qu'attend la jointure de l'itération suivante.
8. `HashAggregate(sum)` : somme finale des contributions de chaque page, qui donne son nouveau rang.

Nous avons vérifié ces propriétés sur les **18 exécutions** du graphe complet : chacune a bien fait 20 itérations, avec
un seul `Exchange` à chaque itération contrôlée et 96 partitions après chaque checkpoint. La somme des rangs est restée
égale à 1 à 4,2e-12 près pour le PageRank et à 1e-14 près pour le PPR.

### Difficultés rencontrées

- **Téléchargement** : le téléchargement du `.gz` (2,2 Go) s'interrompait plusieurs fois. Nous l'avons repris avec un
  téléchargement reprenable (`curl -C -`).
- **Droits IAM** : la création du cluster échouait tant que le compte de service Compute par défaut n'avait pas le rôle
  Dataproc Worker.
- **Échec en fin de calcul sur le graphe complet** : après les 20 itérations, l'étape qui récupère le top 20 avec les
  titres (jointure avec toute la table des titres) faisait tuer les exécuteurs (`Exit code 143`). Comme
  `localCheckpoint` n'est pas tolérant aux pannes, tout le calcul échouait et 25 minutes d'itérations étaient perdues.
  Nous avons modifié le programme pour qu'il enregistre les mesures **avant** cette étape, et pour qu'il ne cherche les
  titres que pour les 20 pages retenues.

## Conclusion

Nous avons implémenté le PageRank et le PageRank personnalisé avec l'API DataFrame de PySpark et les avons fait tourner
sur le graphe complet de Wikipédia en anglais. Le centre de Wikipédia, au sens du PageRank, est la page United States.
Vu depuis Nantes, le classement fait d'abord apparaître les pages administratives et géographiques qui entourent la
ville, puis, une fois la centralité générale retirée par le rapport PPR/PR, des pages proprement nantaises.

Sur le plan des performances, passer de 2 à 6 workers divise le temps d'une itération par 2,8 pour le PageRank et par
2,9 pour le PPR, avec une efficacité qui reste au-dessus de 93 %. Les deux calculs coûtent le même temps, comme attendu.
Le plan physique montre que le co-partitionnement des liens et des rangs en 96 partitions supprime le shuffle de la
jointure, et que le checkpoint empêche le plan de grossir d'une itération à l'autre. Les mesures répétées sont restées
stables, avec moins de 10 % de variation sur le temps par itération.

## Limites

- Le classement PPR/PR présenté n'utilise pas de plancher sur le PR : il est dominé par des pages qui n'ont que Nantes
  comme source, et le classement corrigé n'a pas été calculé sur le graphe complet.
- Trois mesures par configuration : les écarts-types donnent un ordre de grandeur plutôt qu'une valeur précise.
- Les explications des écarts à l'accélération idéale et de la dispersion de la préparation sont des hypothèses, faute
  d'avoir analysé le détail des étapes.
- `localCheckpoint` n'est pas tolérant aux pannes.
- L'effet de l'AQE n'a été observé qu'en local, sur un graphe jouet.
- La comparaison avec l'instantané de 2008 (bonus) n'a pas été réalisée.

## Références

Brin et Page (1998) ; Page, Brin, Motwani et Winograd (1999) ; Haveliwala (2002) ; Gleich (2015) ; Zaharia et al. (2012) ;
Armbrust et al. (2015) ; Consonni, Laniado et Montresor, WikiLinkGraphs (2019).
