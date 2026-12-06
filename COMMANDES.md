# Commandes – Parties 1 à 3

## Partie 1 – Cluster
```bash
cd fastfood
docker compose up -d
docker compose ps                       # 7 conteneurs "running"

# Topic Kafka orders (3 partitions)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --topic orders --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders

# Bucket lake (déjà créé par le conteneur mc) – vérification
docker exec mc mc ls local/

# SparkSession sur spark://spark-master:7077
docker exec -it jupyter spark-submit --master spark://spark-master:7077 \
  /home/jovyan/work/partie1_cluster.py
```
Captures : http://localhost:8080 (2 Workers ALIVE) et http://localhost:9001 (bucket lake).

## Partie 2 – RDD
```bash
# Générer l'historique (50 000 événements) + le référentiel restaurants
docker exec -it -w /home/jovyan/data jupyter python /home/jovyan/work/producer.py --mode file --n 50000 --out orders_history.jsonl
docker exec -it -w /home/jovyan/data jupyter python /home/jovyan/work/producer.py --mode ref --out restaurants.json

# Copier dans MinIO
docker exec mc mc cp /data/orders_history.jsonl local/lake/bronze/history/
docker exec mc mc cp /data/restaurants.json     local/lake/ref/
docker exec mc mc ls --recursive local/lake/

# Lancer (KEEP_UI=1 garde la Spark UI 4040 ouverte pour capturer le DAG)
docker exec -it -e KEEP_UI=1 -w /home/jovyan/work jupyter python partie2_rdd.py
```
DAG : http://localhost:4040 → Jobs → job → DAG Visualization / Stages.

## Partie 3 – Spark SQL / DataFrames
```bash
docker exec -it -e KEEP_UI=1 -w /home/jovyan/work jupyter python partie3_sql.py | tee partie3_output.txt
docker exec mc mc ls --recursive local/lake/silver/orders_history/   # partitions city=...
```

## Utile
```bash
docker compose logs -f spark-worker-1   # débogage
docker compose down                     # arrêt (ajouter -v pour effacer MinIO)
```
