# SahlPay — Analyse de transactions avec Spark

SahlPay est un projet réalisé en binôme dans le module Écosystème Big Data 2 à l’EMSI Rabat. Nous sommes partis d’un historique de transactions pour calculer des indicateurs par ville et par catégorie de commerçant. Nous avons ensuite utilisé Kafka pour traiter les transactions au fil de leur arrivée, puis étudié les liens entre les comptes, les appareils et les commerçants avec GraphFrames et GraphX.

**Binôme** — Kenza ASSAHILI et Mohammed Riane SOURI  
**Encadrement** — Pr. Meryem ENNAKRI

## Lancer le projet

Il faut Docker Desktop avec Docker Compose. Depuis le dossier `SahlPay`, lancer :

```bash
docker compose up -d
docker compose ps
```

Ouvrir ensuite [JupyterLab](http://localhost:8888/lab). L’interface [Spark Master](http://localhost:8080) permet de vérifier que les deux workers sont actifs.

## Exécuter les traitements

Dans JupyterLab, suivre l’ordre des notebooks :

| Fichier | Ce qu’on y fait |
|---|---|
| `01_verification_cluster.ipynb` | Vérifier que Spark se connecte au cluster et que les workers répondent. |
| `02_batch_rdd.ipynb` | Calculer les indicateurs de l’historique avec les RDD. |
| `03_batch_sql.ipynb` | Refaire les agrégats avec les DataFrames et Spark SQL, puis enrichir les paiements avec le référentiel des commerçants. |
| `04_streaming_kafka.ipynb` | Lire les transactions du topic `transactions` et tester le traitement en micro-lots. |
| `05_gold_delta.ipynb` | Construire et relire les indicateurs de la couche Gold. |
| `06_graphframes.ipynb` | Construire le graphe, repérer les motifs et exporter les sommets et arêtes pour GraphX. |

Pour alimenter Kafka depuis le Mac pendant le test de streaming, lancer dans un deuxième terminal :

```bash
python producer.py --mode kafka --bootstrap localhost:9092 --rate 20 --max-events 400
```

Depuis un conteneur du projet, l’adresse du broker est `kafka:29092`.

Une fois les sommets et les arêtes exportés par le notebook 06, lancer le traitement Scala :

```bash
docker compose exec jupyter spark-shell \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=1g \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  -i /app/07_graphx.scala
```

## Environnement et dépendances

La version utilisée pour le projet est Spark **3.5.5**, avec Scala **2.12.18**. Le projet utilise PySpark pour le batch et le streaming, Kafka pour l’ingestion, MinIO avec le connecteur Hadoop S3A **3.3.4** pour le stockage, Delta Lake pour les indicateurs Gold, GraphFrames côté Python et GraphX côté Scala. Le producteur Kafka utilise le paquet Python `kafka-python`.

Le `Dockerfile`, le fichier `docker-compose.yml` et les cellules d’initialisation des notebooks définissent l’environnement et les dépendances des traitements.