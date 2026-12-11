#!/usr/bin/env bash
# Toutes les commandes Google Cloud du projet, en un seul script.
#
#   export PROJECT=ID_DU_PROJET BUCKET=pagerank-wiki-TONNOM-12345     # BUCKET unique au monde
#   bash scripts/gcp.sh setup "LIEN_ZENODO"       # bucket + code + données (une fois)
#   bash scripts/gcp.sh cluster 2                 # crée le cluster (2 workers)
#   bash scripts/gcp.sh convert 0.1 data10        # .gz -> parquet (0.1 = 10 % ; 1.0 data = jeu complet)
#   bash scripts/gcp.sh run data10 2n 4           # 3 répétitions x (PR, PPR) ; 4 exécuteurs (2 par worker)
#   bash scripts/gcp.sh resize 4                  # passe à 4 workers (puis : run data10 4n 8)
#   bash scripts/gcp.sh ratio data10 6n 12        # rapport PPR/PR
#   bash scripts/gcp.sh fetch data10              # récupère results/ et trace les graphiques
#   bash scripts/gcp.sh delete                    # À LANCER dès que les jobs sont finis (un cluster allumé coûte)
set -euo pipefail

# ---- configuration commune (identique pour 2, 4 et 6 workers : mesures comparables) -------------
: "${PROJECT:?export PROJECT=ID_DU_PROJET}"
: "${BUCKET:?export BUCKET=nom-de-bucket-unique}"
REGION=${REGION:-europe-west1}
ZONE=${ZONE:-europe-west1-b}
CLUSTER=${CLUSTER:-pr-cluster}
MACHINE=${MACHINE:-n2-standard-4}      # 4 vCPU, 16 Go : maître et workers identiques
PARTITIONS=${PARTITIONS:-96}           # P, même valeur partout (multiple de 8, 16 et 24 coeurs)
RUNS=${RUNS:-3}                        # répétitions par mesure
RAW_FILE=${RAW_FILE:-enwiki.wikilink_graph.2018-03-01.csv.gz}
HERE=$(cd "$(dirname "$0")/.." && pwd)

gcloud config set project "$PROJECT" >/dev/null
gcloud config set dataproc/region "$REGION" >/dev/null

# soumet un script PySpark du bucket au cluster : submit <script.py> <nb exécuteurs> -- <arguments du script>
submit() {
  local script=$1 execs=$2; shift 2
  gcloud dataproc jobs submit pyspark "gs://$BUCKET/code/$script" \
    --cluster="$CLUSTER" --region="$REGION" --properties=spark.executor.instances="$execs" "$@"
}

cmd=${1:-help}; shift || true
case "$cmd" in
  setup)    # bucket, code, données (sans passer par le disque local : le fichier fait 2,4 Go)
    url=${1:?lien de téléchargement Zenodo du fichier $RAW_FILE}
    gcloud storage buckets create "gs://$BUCKET" --location="$REGION" || echo "(bucket déjà existant ?)"
    gcloud storage cp "$HERE"/pyspark_df/*.py "gs://$BUCKET/code/"
    curl -L "$url" | gcloud storage cp - "gs://$BUCKET/raw/$RAW_FILE"
    gcloud storage ls -l "gs://$BUCKET/raw/"                # attendu : environ 2,4 Go
    ;;
  cluster)  # dynamicAllocation=false : obligatoire (mesures comparables, localCheckpoint sûr)
    workers=${1:-2}
    gcloud dataproc clusters create "$CLUSTER" \
      --region="$REGION" --zone="$ZONE" --image-version=2.2-debian12 \
      --master-machine-type="$MACHINE" --master-boot-disk-size=50 \
      --num-workers="$workers" --worker-machine-type="$MACHINE" --worker-boot-disk-size=100 \
      --max-idle=60m --max-age=10h --enable-component-gateway \
      --properties="spark:spark.dynamicAllocation.enabled=false,spark:spark.executor.cores=2,spark:spark.executor.memory=4g,spark:spark.executor.memoryOverhead=1g,spark:spark.sql.shuffle.partitions=$PARTITIONS"
    ;;         # --max-idle / --max-age : le cluster se supprime seul (filet de sécurité budget)
  convert)  # une seule lecture mono-tâche du .gz, pour toutes les mesures
    fraction=${1:?fraction : 0.1 ou 1.0}; out=${2:?dossier de sortie : data10 ou data}
    extra=(); [ "$fraction" != "1.0" ] && extra=(--fraction "$fraction")
    submit convert.py 4 -- "gs://$BUCKET/raw/$RAW_FILE" "gs://$BUCKET/$out" "${extra[@]}" --partitions "$PARTITIONS"
    ;;
  run)      # RUNS répétitions x (PR, PPR) pour la taille de cluster actuelle : un job Spark neuf à chaque fois
    D=${1:?dossier de données : data10 ou data}; LABEL=${2:?label : 2n, 4n ou 6n}; EXEC=${3:?exécuteurs : 2 par worker}
    read -ra extra_args <<< "${EXTRA:-}"            # options en plus pour pagerank_core.py, ex. EXTRA="--aqe on"
    mkdir -p logs
    for RUN in $(seq 1 "$RUNS"); do
      for MODE in pr ppr; do
        echo "=== $D $LABEL run $RUN $MODE ==="
        submit pagerank_core.py "$EXEC" -- --links "gs://$BUCKET/$D/links.parquet" --titles "gs://$BUCKET/$D/titles.parquet" \
          --mode "$MODE" --label "$LABEL" --run "$RUN" --partitions "$PARTITIONS" \
          --out "gs://$BUCKET/results_$D/$LABEL" "${extra_args[@]}" 2>&1 | tee -a "logs/${D}_${LABEL}.log"
      done
    done
    ;;
  resize)
    gcloud dataproc clusters update "$CLUSTER" --region="$REGION" --num-workers="${1:?nombre de workers}"
    ;;
  ratio)    # après PR et PPR sur la même configuration (rangs écrits au run 1)
    D=${1:?}; LABEL=${2:?}; EXEC=${3:?}
    submit ratio.py "$EXEC" -- --pr "gs://$BUCKET/results_$D/$LABEL/pr.parquet" --ppr "gs://$BUCKET/results_$D/$LABEL/ppr.parquet" \
      --titles "gs://$BUCKET/$D/titles.parquet" --out "gs://$BUCKET/results_$D/ratio_2018"
    ;;
  fetch)    # JSON et plans dans ./results (sans les parquet), puis graphiques
    D=${1:?dossier de données : data10 ou data}
    mkdir -p "$HERE/results"
    gcloud storage cp -r "gs://$BUCKET/results_$D/*" "$HERE/results/"
    find "$HERE/results" -name "*.parquet" -prune -exec rm -rf {} + 2>/dev/null || true
    python3 "$HERE/create_individual_graphs.py" "$HERE/results" --out "$HERE"
    ;;
  delete)
    gcloud dataproc clusters delete "$CLUSTER" --region="$REGION" --quiet
    gcloud dataproc clusters list --region="$REGION"        # doit être vide
    ;;
  *) sed -n '2,14p' "$0"; exit 1 ;;
esac
