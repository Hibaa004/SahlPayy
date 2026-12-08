# Guide SahlPay : parties 2 à 6

> **Échéances** : Jalon 1 (parties 1-2-3) le **29/11/2026** · Jalon 2 (parties 4-5-6 + soutenance) le **20/12/2026**.
> Priorité immédiate : finir les parties 2 et 3.

Rappels liés à **votre** environnement :
- Dans Jupyter, `./work` est monté sur `/home/work` et `./data` sur `/home/data`. Les fichiers générés sont donc dans `/home/data/data/`.
- **Les Workers n'ont pas accès à `/home/data`** : un `sc.textFile("/home/data/...")` échouera sur les executors. Il faut **passer par MinIO (`s3a://lake/...`)**.
- Le réseau Docker s'appelle `sahlpay_default` (nom du dossier). Vérifiez-le avec `docker network ls`.
- Les Workers ont 2 cœurs et 2 Go chacun. Si une seule application Spark tourne à la fois, elle reçoit les 4 cœurs. **Arrêtez la session d'un notebook (`spark.stop()`) avant d'en lancer une autre**, sinon la deuxième application attend des ressources (« WAITING »).

---

## 0. Préparation commune (une seule fois)

### 0.1 Copier les données dans MinIO (client `mc`)
Le client `mc` sert aussi à la capture obligatoire `mc ls --recursive local/lake/`.

```powershell
docker run --rm -it --network sahlpay_default -v ${PWD}/data/data:/src --entrypoint /bin/bash heyvaldemar/minio-client:2025.8.13 -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc cp /src/transactions_history.jsonl local/lake/bronze/history/ && mc cp /src/merchants.json local/lake/ref/merchants/ && mc ls --recursive local/lake/"
```

Pour les captures, ouvrez un shell `mc` réutilisable :
```powershell
docker run --rm -it --network sahlpay_default --entrypoint /bin/bash heyvaldemar/minio-client:2025.8.13
```
puis, dans ce shell : `mc alias set local http://minio:9000 minioadmin minioadmin` et `mc ls --recursive local/lake/`.

### 0.2 Un module commun pour la SparkSession
Créez `work/work/common.py` pour ne pas recopier la configuration dans chaque notebook :

```python
from pyspark.sql import SparkSession

BASE_PKGS = [
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "io.delta:delta-spark_2.12:3.2.0",
]
GRAPHFRAMES = "graphframes:graphframes:0.8.3-spark3.5-s_2.12"
LAKE = "s3a://lake"

def get_spark(app_name, graphframes=False):
    pkgs = BASE_PKGS + ([GRAPHFRAMES] if graphframes else [])
    b = (SparkSession.builder.appName(app_name)
         .master("spark://spark-master:7077")
         .config("spark.driver.host", "jupyter")
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.jars.packages", ",".join(pkgs))
         .config("spark.jars.repositories", "https://repos.spark-packages.org")
         .config("spark.jars.ivy", "/tmp/ivy")
         .config("spark.executor.memory", "1g")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "8")   # 200 par défaut : trop pour 4 cœurs
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
```

Dans un notebook : `from common import get_spark, LAKE` puis `spark = get_spark("SahlPay-P2")`.

> Pour la partie 2, mesurez les temps **avec la même configuration** qu'en partie 3, afin que la comparaison RDD/DataFrame soit honnête.

---

## Partie 2 : SparkCore (RDD), dans `partie2.ipynb`

```python
import json, time
sc = spark.sparkContext
PATH = f"{LAKE}/bronze/history/transactions_history.jsonl"

t0 = time.time()
raw    = sc.textFile(PATH)                          # transformation (lazy)
events = raw.map(json.loads)                        # transformation
# Le producteur injecte ~2 % de doublons (même tx_id + status) : on les retire
completed = (events.filter(lambda e: e["status"] == "COMPLETED")
                   .map(lambda e: (e["tx_id"], e))
                   .reduceByKey(lambda a, b: a)     # dédoublonnage : 1er shuffle
                   .values()
                   .cache())

# Q3 : montant total par ville
total_city = (completed.map(lambda e: (e["city"], e["amount_mad"]))
                       .reduceByKey(lambda a, b: a + b))

# Q4 : moyenne en UN seul passage : (somme, nombre)
sum_count = completed.map(lambda e: (e["city"], e["amount_mad"])).aggregateByKey(
    (0.0, 0),
    lambda acc, v: (acc[0] + v, acc[1] + 1),        # dans une partition
    lambda a, b: (a[0] + b[0], a[1] + b[1]))        # entre partitions
avg_city = sum_count.mapValues(lambda sc_: (round(sc_[0], 2), sc_[1], round(sc_[0] / sc_[1], 2)))

res = sorted(avg_city.collect(), key=lambda x: -x[1][0])   # ACTION
print(f"{'Ville':<12}{'Total MAD':>15}{'Nb':>8}{'Moyenne':>10}")
for city, (tot, n, avg) in res:
    print(f"{city:<12}{tot:>15,.2f}{n:>8}{avg:>10.2f}")

# Q5 : top 5 commerçants (paiements P2M validés)
top5 = (completed.filter(lambda e: e["type"] == "P2M")
                 .map(lambda e: (e["payee_id"], 1))
                 .reduceByKey(lambda a, b: a + b)
                 .takeOrdered(5, key=lambda kv: -kv[1]))   # ACTION
print(top5)
print("Temps RDD :", round(time.time() - t0, 2), "s")
```

```python
# Q6 : lineage
print(avg_city.toDebugString().decode())
```

**Q6, à mettre dans le rapport.** Les transformations (lazy) sont `textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey`, `mapValues` et `values`. Les actions sont `collect`, `takeOrdered`, `count` et `take`. Rien ne s'exécute avant une action.

**Q7, à mettre dans le rapport :**
- Capture : http://localhost:4040, onglet *Jobs*, puis le job du `collect`, puis *DAG Visualization*. Faites aussi une capture de l'onglet *Stages*.
- Nombre de stages : chaque `reduceByKey`/`aggregateByKey` crée une **frontière de stage**, parce qu'il faut un shuffle. Avec le dédoublonnage, on obtient 3 stages. Dans les jobs suivants, les stages déjà calculés apparaissent comme *skipped* grâce au `cache()` et aux fichiers de shuffle réutilisés.
- Shuffle de `reduceByKey` : Spark fait d'abord une **pré-agrégation locale (combiner)** dans chaque partition (*map side*). Il redistribue ensuite les paires par hachage de la clé (ville) vers les partitions de réduction, en passant par le disque et le réseau entre executors.
- Tolérance aux pannes : un RDD conserve son *lineage* (la suite des transformations depuis la source). Si un executor perd une partition, Spark **recalcule uniquement cette partition** à partir du fichier source dans MinIO, sans réplication des données.

**Conseil** : notez les temps dans un petit tableau (temps RDD contre DataFrame contre SQL) pour la partie 3.

---

## Partie 3 : Spark SQL et DataFrames, dans `partie3.ipynb`

```python
from pyspark.sql.types import *
from pyspark.sql import functions as F
import time

tx_schema = StructType([
    StructField("tx_id", StringType(), False),
    StructField("type", StringType()),
    StructField("payer_wallet", StringType()),
    StructField("payee_id", StringType()),
    StructField("device_id", StringType()),
    StructField("city", StringType()),
    StructField("channel", StringType()),
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("event_time", TimestampType()),
])
merchant_schema = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("category", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])

tx = spark.read.schema(tx_schema).json(f"{LAKE}/bronze/history/transactions_history.jsonl")
merchants = spark.read.schema(merchant_schema).json(f"{LAKE}/ref/merchants/")
completed = tx.filter("status = 'COMPLETED'").dropDuplicates(["tx_id", "status"]).cache()
```

**Q2, API DataFrame puis SQL :**
```python
t0 = time.time()
by_city = (completed.groupBy("city")
           .agg(F.round(F.sum("amount_mad"), 2).alias("total_mad"),
                F.count("*").alias("nb"),
                F.round(F.avg("amount_mad"), 2).alias("moyenne"))
           .orderBy(F.desc("total_mad")))
by_city.show()
print("DataFrame :", round(time.time() - t0, 2), "s")

completed.createOrReplaceTempView("completed")
t0 = time.time()
spark.sql("""SELECT city, ROUND(SUM(amount_mad),2) total_mad, COUNT(*) nb,
                    ROUND(AVG(amount_mad),2) moyenne
             FROM completed GROUP BY city ORDER BY total_mad DESC""").show()
print("SQL :", round(time.time() - t0, 2), "s")
```
Les résultats doivent être **identiques** à ceux de la partie 2. C'est un bon point de contrôle à montrer dans le rapport.

**Q3, jointure P2M et merchants :**
```python
p2m = completed.filter("type = 'P2M'")
joined = p2m.join(merchants.withColumnRenamed("city", "m_city"),
                  p2m.payee_id == merchants.merchant_id, "inner")
cat_city = (joined.groupBy("category", "city")
            .agg(F.round(F.sum("amount_mad"), 2).alias("total_mad"), F.count("*").alias("nb"))
            .orderBy("city", F.desc("total_mad")))
cat_city.show(50)
```

**Q4, UDF contre `when/otherwise` :**
```python
from pyspark.sql.functions import udf

@udf(StringType())
def amount_band(a):
    if a is None: return None
    return "micro" if a < 50 else ("standard" if a <= 2000 else "eleve")

def band_native(c):
    return (F.when(c < 50, "micro").when(c <= 2000, "standard").otherwise("eleve"))

for name, col in [("UDF Python", amount_band("amount_mad")), ("when/otherwise", band_native(F.col("amount_mad")))]:
    t0 = time.time()
    tx.withColumn("amount_band", col).write.format("noop").mode("overwrite").save()  # force le calcul complet
    print(name, round(time.time() - t0, 2), "s")
```
Pourquoi la seconde version est plus rapide : une UDF Python est une **boîte noire** pour Catalyst, qui ne peut donc pas l'optimiser. De plus, chaque ligne est **sérialisée de la JVM vers un processus Python** puis renvoyée (pickle). `when/otherwise` reste une expression native : elle est optimisée, passe par le *codegen* de Tungsten et s'exécute dans la JVM.

**Q5, écriture Silver partitionnée :**
```python
silver = (tx.dropDuplicates(["tx_id", "status"])
            .withColumn("amount_band", band_native(F.col("amount_mad")))
            .withColumn("date", F.to_date("event_time")))
silver.write.mode("overwrite").partitionBy("city").parquet(f"{LAKE}/silver/transactions_history/")
```
Pour la preuve, faites `mc ls --recursive local/lake/silver/` : vous devez voir les dossiers `city=Casablanca/`, etc.

**Q6, `explain(True)` :**
```python
joined.explain(True)
```
Dans le rapport, annotez les 4 sections :
- *Parsed Logical Plan* : la requête telle qu'elle a été écrite ;
- *Analyzed* : les colonnes et types sont résolus grâce au schéma ;
- *Optimized Logical Plan* : on doit y voir le **predicate pushdown** (`isnotnull`, `status = COMPLETED` poussé dans le scan) et le **column pruning** ;
- *Physical Plan* : merchants fait 300 lignes, bien moins que 10 Mo (`spark.sql.autoBroadcastJoinThreshold`), donc on obtient un **BroadcastHashJoin**.

Bonus apprécié : forcez un SortMergeJoin et comparez les deux plans et les deux temps.
```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
joined.explain()    # -> SortMergeJoin + Exchange hashpartitioning
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10*1024*1024)
```

**Q7, à mettre dans le rapport (RDD, DataFrame, Dataset)** :

| | RDD | DataFrame | Dataset |
|---|---|---|---|
| Typage | objets JVM/Python, sans schéma | `Row` avec schéma, vérifié à l'exécution | typé à la compilation (Scala/Java seulement) |
| Optimiseur | aucun (votre code est exécuté tel quel) | Catalyst + Tungsten | Catalyst + Tungsten (avec encodeurs) |
| En PySpark | lambdas Python, donc sérialisation | exécuté entièrement dans la JVM | n'existe pas |

Appuyez-vous sur **vos** temps mesurés : l'écart vient des lambdas Python, de l'absence de *pushdown* et de la mémoire hors tas compacte de Tungsten.

**Fin du jalon 1** : README, captures (Master UI, DAG/stages P2 et P3, explain), rapport des parties 1 à 3, puis `git commit` et `git push`.

---

## Partie 4 : Structured Streaming

### Lancer le producteur (depuis le conteneur Jupyter, où `kafka-python` est installé)
```powershell
docker exec -it jupyter python /home/data/producer.py --mode kafka --rate 20 --out /home/data/data --bootstrap kafka:9092
```

### Piège important : le sink console
Le sink `console` écrit sur la **sortie standard du driver**, pas dans la cellule du notebook. Deux solutions :
- `docker logs -f jupyter` dans un autre terminal (c'est là que les micro-batches s'affichent) ;
- **plus propre** : écrire les parties 4 et 5 en scripts `.py` et les lancer avec `spark-submit`, ce qui donne des captures nettes :

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=jupyter --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 /home/work/work/partie4.py
```
(Si vous réutilisez `common.py`, la configuration S3/Delta est déjà prise en compte, car `--packages` et `.config(...)` se combinent.)

### `partie4.py`
```python
from pyspark.sql import functions as F
from common import get_spark, LAKE
from schemas import tx_schema     # mettez tx_schema de la partie 3 dans work/work/schemas.py

spark = get_spark("SahlPay-P4-Streaming")

kafka_df = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "latest")
    .load())

# Q2 : value (binaire) -> colonnes typées
parsed = (kafka_df
    .select(F.col("value").cast("string").alias("json"),
            "partition", "offset", F.col("timestamp").alias("kafka_ts"))
    .select(F.from_json("json", tx_schema).alias("t"), "json", "partition", "offset", "kafka_ts")
    .select("t.*", "json", "partition", "offset", "kafka_ts"))

# Q3 : flux brut en console (append)
q_console = (parsed.drop("json").writeStream.format("console")
    .outputMode("append").option("truncate", False).option("numRows", 10)
    .trigger(processingTime="10 seconds").start())

# Q4 : Bronze JSON brut, avec son propre checkpoint
q_bronze = (kafka_df.selectExpr("CAST(key AS STRING) key", "CAST(value AS STRING) value",
                                "topic", "partition", "offset", "timestamp")
    .writeStream.format("json")
    .option("path", f"{LAKE}/bronze/transactions_raw/")
    .option("checkpointLocation", f"{LAKE}/checkpoints/bronze_raw/")
    .trigger(processingTime="30 seconds").start())

# Q5 : comptage ville x statut (complete)
q_counts = (parsed.groupBy("city", "status").count()
    .orderBy("city", "status")
    .writeStream.format("console").outputMode("complete")
    .trigger(processingTime="10 seconds").start())

# Q6 : watermark 10 min.
# ATTENTION : en mode complete, le watermark est IGNORÉ (Spark garde tout l'état).
# Pour observer l'effet du watermark, utilisez une agrégation fenêtrée en mode update :
late_demo = (parsed.withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "5 minutes"), "city").count()
    .writeStream.format("console").outputMode("update").option("truncate", False)
    .trigger(processingTime="10 seconds").start())

spark.streams.awaitAnyTermination()
```

**Q6, exemple à tirer de vos logs.** Le *watermark* vaut `max(event_time vu) - 10 min`. Un événement en retard de 15 minutes porte un `event_time` **antérieur au watermark**. Sa fenêtre est déjà finalisée et son état a été purgé, donc **il est ignoré** : le comptage de cette fenêtre n'augmente plus.

Pour le prouver :
- dans la sortie JSON de progression (`query.lastProgress`, ou le log `eventTime.watermark`), relevez la valeur du watermark ;
- montrez une ligne Bronze dont `event_time` est inférieur à ce watermark ;
- montrez que la fenêtre correspondante n'a pas bougé. `lastProgress["stateOperators"][0]["numRowsDroppedByWatermark"]` donne directement le nombre d'événements écartés.

Le producteur génère des retards de 1 à 15 minutes, donc vous en trouverez.

**Q7, théorie** : le flux est une table *infinie* à laquelle on ajoute des lignes ; chaque trigger exécute la requête de manière incrémentale (source → transformation → sink).
- `processingTime` : un micro-batch toutes les N secondes, latence d'environ 100 ms ou plus, exactly-once.
- `continuous` : latence de l'ordre de la milliseconde, at-least-once, et uniquement des opérations de type map (pas d'agrégation).
- Modes de sortie : `append` (seulement les nouvelles lignes définitives), `update` (lignes modifiées), `complete` (toute la table de résultats).

---

## Partie 5 : Pipeline de production, dans `partie5.py` (via spark-submit)

```python
from pyspark.sql import functions as F
from common import get_spark, LAKE
from schemas import tx_schema, merchant_schema

spark = get_spark("SahlPay-P5-Pipeline")
merchants = spark.read.schema(merchant_schema).json(f"{LAKE}/ref/merchants/")

src = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "transactions")
       .option("startingOffsets", "earliest")     # 1er démarrage ; ensuite c'est le checkpoint qui décide
       .option("maxOffsetsPerTrigger", 2000)
       .load()
       .select(F.from_json(F.col("value").cast("string"), tx_schema).alias("t"))
       .select("t.*"))

# 1. Dédoublonnage + watermark
#    Spark 3.5 : dropDuplicatesWithinWatermark dédoublonne sur (tx_id, status) sans exiger event_time dans la clé
clean = (src.withWatermark("event_time", "10 minutes")
            .dropDuplicatesWithinWatermark(["tx_id", "status"]))
#    (alternative classique : .dropDuplicates(["tx_id", "status", "event_time"]))

# 2. Enrichissement stream-static (left join : les P2P n'ont pas de commerçant)
m = merchants.select("merchant_id", "name", "category",
                     F.col("latitude").alias("m_lat"), F.col("longitude").alias("m_lon"))
enriched = (clean.join(m, clean.payee_id == m.merchant_id, "left")
            .withColumn("amount_band", F.when(F.col("amount_mad") < 50, "micro")
                        .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve"))
            .withColumn("date", F.to_date("event_time")))

# 3. Silver
q_silver = (enriched.writeStream.format("parquet")
    .option("path", f"{LAKE}/silver/transactions_clean/")
    .option("checkpointLocation", f"{LAKE}/checkpoints/silver/")
    .partitionBy("city", "date")
    .outputMode("append").trigger(processingTime="30 seconds").start())

# 4a. Tumbling 10 min -> 5. Gold Delta
#     On compte les transactions par leur état final (COMPLETED/REJECTED), pas les événements
final = enriched.filter(F.col("status").isin("COMPLETED", "REJECTED"))
tumbling = (final.groupBy(F.window("event_time", "10 minutes"), "city")
    .agg(F.count("*").alias("nb_tx"),
         F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad"))), 2).alias("montant_total"))
    .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
            "city", "nb_tx", "montant_total"))
q_gold = (tumbling.writeStream.format("delta").outputMode("append")
    .option("checkpointLocation", f"{LAKE}/checkpoints/gold_kpi_city_10min/")
    .trigger(processingTime="1 minute")
    .start(f"{LAKE}/gold/kpi_city_10min/"))

# 4b. Sliding 10 min / 5 min : taux de rejet
sliding = (final.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
    .agg(F.count("*").alias("total"),
         F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected"))
    .withColumn("taux_rejet", F.round(F.col("rejected") / F.col("total"), 4)))
q_sliding = (sliding.writeStream.format("console").outputMode("update")
    .option("truncate", False).trigger(processingTime="30 seconds").start())

# 4c. Session window par device (5 min d'inactivité)
sessions = (enriched.groupBy(F.session_window("event_time", "5 minutes"), "device_id")
    .agg(F.count("*").alias("nb_tx"))
    .withColumn("duree_s", F.col("session_window.end").cast("long") - F.col("session_window.start").cast("long")))
q_sessions = (sessions.writeStream.format("console").outputMode("append")
    .option("truncate", False).trigger(processingTime="30 seconds").start())

spark.streams.awaitAnyTermination()
```

> Le Gold en mode `append` ne publie une fenêtre que lorsque le watermark l'a dépassée, soit environ 10 min plus 10 min de watermark. **Laissez tourner au moins 25 à 30 minutes** avant de relire la table.

**5. Relecture batch et historique** (notebook) :
```python
gold = spark.read.format("delta").load(f"{LAKE}/gold/kpi_city_10min/")
gold.orderBy("window_start", "city").show(50, False)
spark.sql(f"DESCRIBE HISTORY delta.`{LAKE}/gold/kpi_city_10min/`") \
     .select("version", "timestamp", "operation", "operationParameters", "operationMetrics").show(truncate=False)
```

**6. Reprise après arrêt.** Suivez ce protocole et faites des captures à chaque étape :
1. Comptez la Silver : `spark.read.parquet(f"{LAKE}/silver/transactions_clean/").count()` et le nombre de doublons (`groupBy("tx_id","status").count().filter("count>1").count()`, qui doit valoir 0).
2. Relevez le dernier fichier d'offsets : `mc ls local/lake/checkpoints/silver/offsets/`, puis `mc cat local/lake/checkpoints/silver/offsets/<dernier>`. Il contient `{"transactions":{"0":…,"1":…,"2":…}}`, soit l'offset de chacune des 3 partitions.
3. **Ctrl+C** sur le `spark-submit`. Le producteur continue pendant **2 minutes**.
4. Relancez la même commande. Le premier batch reprend **exactement** aux offsets du checkpoint : comparez avec `numInputRows` du premier micro-batch, qui doit être un gros batch d'environ 2 min × 20 évts/s, soit à peu près 2 400.
5. Recomptez : la Silver a augmenté sans aucun doublon.
6. Kafka :
```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
```
```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```
```powershell
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic transactions
```
**Point à commenter (souvent demandé en soutenance)** : Structured Streaming **ne commite pas** ses offsets dans Kafka. Le groupe `spark-kafka-source-…` change à chaque démarrage et n'a pas de *committed offset* (CURRENT-OFFSET vide) ou est absent. Ce sont les offsets du **checkpoint** qui font foi. Comparez-les aux *end offsets* donnés par `kafka-get-offsets.sh` : la différence correspond au *lag*.

**7. Exactly-once, à mettre dans le rapport.** La garantie repose sur trois éléments :
- **source rejouable** : Kafka conserve les messages, et on peut relire n'importe quel offset ;
- **checkpoint / WAL** : les offsets de chaque batch sont écrits *avant* le traitement, et l'état est versionné ;
- **sink idempotent ou transactionnel** : le sink fichier/Parquet tient un journal `_spark_metadata` des batches commités, et Delta utilise un `_delta_log` transactionnel. Un batch rejoué n'est donc jamais écrit deux fois.

Le sink console n'a ni idempotence ni transaction : il affiche, et un batch rejoué est affiché à nouveau. Il est donc *at-least-once* au mieux.

---

## Partie 6 : GraphFrames (PySpark) et GraphX (Scala)

**Source conseillée** : `silver/transactions_history/` (les 50 000 événements de la partie 3). Elle contient tous les scénarios injectés. La Silver *streaming* n'en contient qu'une partie, selon la durée de fonctionnement. Justifiez ce choix dans le rapport, ou faites l'union des deux.

### 6.1 et 6.2 : préparation et GraphFrame, dans `partie6_graphframes.ipynb`
```python
from common import get_spark, LAKE
from pyspark.sql import functions as F
spark = get_spark("SahlPay-P6-GraphFrames", graphframes=True)
from graphframes import GraphFrame        # après la création de la session (le jar fournit le module Python)

silver = spark.read.parquet(f"{LAKE}/silver/transactions_history/")
tx = silver.filter("status = 'COMPLETED'").dropDuplicates(["tx_id"])

# Sommets
wallets = (tx.select(F.col("payer_wallet").alias("id"))
             .union(tx.filter("type='P2P'").select(F.col("payee_id").alias("id")))
             .distinct().withColumn("type", F.lit("wallet")))
devices = tx.select(F.col("device_id").alias("id")).distinct().withColumn("type", F.lit("device"))
merchants_v = (spark.read.json(f"{LAKE}/ref/merchants/")
               .select(F.col("merchant_id").alias("id")).withColumn("type", F.lit("merchant")))
vertices = wallets.union(devices).union(merchants_v).dropDuplicates(["id"])

def agg_edges(df, src, dst, rel):
    return (df.groupBy(F.col(src).alias("src"), F.col(dst).alias("dst"))
              .agg(F.count("*").alias("nb_tx"), F.round(F.sum("amount_mad"), 2).alias("montant_total"))
              .withColumn("relationship", F.lit(rel)))

edges = (agg_edges(tx, "payer_wallet", "device_id", "USES_DEVICE")
   .union(agg_edges(tx.filter("type='P2M'"), "payer_wallet", "payee_id", "PAYS"))
   .union(agg_edges(tx.filter("type='P2P'"), "payer_wallet", "payee_id", "TRANSFERS_TO")))

# Exclure les arêtes orphelines
ids = vertices.select("id")
edges = (edges.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
              .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))

vertices, edges = vertices.cache(), edges.cache()
g = GraphFrame(vertices, edges)
vertices.groupBy("type").count().show()
edges.groupBy("relationship").count().show()

# Contrôle des orphelines (doit valoir 0)
orph = edges.join(ids.withColumnRenamed("id", "src"), "src", "left_anti").count() + \
       edges.join(ids.withColumnRenamed("id", "dst"), "dst", "left_anti").count()
print("Arêtes orphelines :", orph)

vertices.write.mode("overwrite").parquet(f"{LAKE}/gold/graph/vertices/")
edges.write.mode("overwrite").parquet(f"{LAKE}/gold/graph/edges/")     # réutilisés par GraphX
```

### 6.3 : motifs et degrés
```python
# Appareils partagés
shared = (g.find("(a)-[e1]->(d); (b)-[e2]->(d)")
   .filter("e1.relationship='USES_DEVICE' AND e2.relationship='USES_DEVICE' AND a.id < b.id"))
shared.groupBy(F.col("d.id").alias("device_id")).count() \
      .withColumnRenamed("count", "nb_paires_comptes").orderBy(F.desc("nb_paires_comptes")).show(10)
# Nombre de comptes par appareil (n comptes => n(n-1)/2 paires ; D-SHARED01 : 25 comptes = 300 paires)
acc_per_dev = (edges.filter("relationship='USES_DEVICE'").groupBy(F.col("dst").alias("device_id"))
               .agg(F.countDistinct("src").alias("nb_comptes")).orderBy(F.desc("nb_comptes")))
acc_per_dev.show(15)

# Transferts circulaires (sous-graphe des transferts uniquement : bien plus rapide)
gt = GraphFrame(vertices.filter("type='wallet'"), edges.filter("relationship='TRANSFERS_TO'"))
cycles = (gt.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
            .filter("a.id < b.id AND a.id < c.id")        # une seule rotation par cycle
            .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
                    (F.col("e1.montant_total") + F.col("e2.montant_total") + F.col("e3.montant_total")).alias("montant")))
cycles.show(truncate=False)

# Chaînes compte -> compte -> commerçant
chains = (g.find("(a)-[e1]->(b); (b)-[e2]->(m)")
   .filter("e1.relationship='TRANSFERS_TO' AND e2.relationship='PAYS'"))
print("chaînes :", chains.count())

# Degrés et comptes collecteurs
in_tr = (gt.inDegrees.join(edges.filter("relationship='TRANSFERS_TO'")
          .groupBy(F.col("dst").alias("id")).agg(F.sum("nb_tx").alias("nb_virements"),
                                                 F.avg(F.col("montant_total")/F.col("nb_tx")).alias("montant_moyen")), "id")
          .orderBy(F.desc("inDegree")))
in_tr.show(15)
gt.outDegrees.orderBy(F.desc("outDegree")).show(10)
```

### 6.4 : GraphX en Scala, dans `work/work/graphx_analysis.scala`
```scala
import org.apache.spark.graphx._
import org.apache.spark.sql.functions._

val LAKE = "s3a://lake"
val v = spark.read.parquet(s"$LAKE/gold/graph/vertices/")
val e = spark.read.parquet(s"$LAKE/gold/graph/edges/").filter($"relationship" === "TRANSFERS_TO")

// VertexId Long unique et stable
val vIds = v.filter($"type" === "wallet").select("id").distinct()
  .rdd.map(_.getString(0)).zipWithIndex().toDF("id", "vid").cache()

val verticesRDD = vIds.rdd.map(r => (r.getLong(1), r.getString(0)))
val edgesRDD = e.join(vIds.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId"), "src")
                .join(vIds.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId"), "dst")
                .rdd.map(r => Edge(r.getAs[Long]("srcId"), r.getAs[Long]("dstId"), r.getAs[Long]("nb_tx")))

val t0 = System.nanoTime
val graph = Graph(verticesRDD, edgesRDD).cache()
println(s"Sommets=${graph.numVertices}  Arêtes=${graph.numEdges}")

val deg = graph.inDegrees.join(verticesRDD).map { case (_, (d, id)) => (id, d) }.toDF("id", "inDegree_graphx")
deg.orderBy(desc("inDegree_graphx")).show(10)

val cc = graph.connectedComponents().vertices
val ccSizes = cc.map(_._2).countByValue().toSeq.sortBy(-_._2)
println("Taille des 10 plus grandes composantes : " + ccSizes.take(10))

val pr = graph.pageRank(0.0001).vertices.join(verticesRDD).map { case (_, (r, id)) => (id, r) }.toDF("id", "pagerank")
pr.orderBy(desc("pagerank")).show(10)
println(s"Temps GraphX : ${(System.nanoTime - t0) / 1e9} s")

deg.join(pr, "id").join(cc.join(verticesRDD).map { case (_, (c, id)) => (id, c) }.toDF("id", "component"), "id")
  .write.mode("overwrite").parquet(s"$LAKE/gold/graph/graphx_metrics/")
```
Lancement : le conteneur Jupyter contient déjà `spark-shell` (même image de base).
```powershell
docker exec -it jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=minioadmin --conf spark.hadoop.fs.s3a.secret.key=minioadmin --conf spark.hadoop.fs.s3a.path.style.access=true --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 -i /home/work/work/graphx_analysis.scala
```
(Fermez d'abord la session du notebook pour libérer les cœurs.)

### 6.5 : comparaison
Relisez `graphx_metrics` côté PySpark et joignez-le à `gt.inDegrees` sur `id`. L'écart doit être nul : `filter(inDegree != inDegree_graphx).count() == 0`. Commentez les points suivants :
- **API** : RDD typés et VertexId de type Long (GraphX) contre DataFrames avec id String et motifs déclaratifs (GraphFrames) ;
- **temps d'exécution** ;
- **algorithmes** : GraphX dispose de Pregel ; GraphFrames s'appuie en partie sur GraphX ;
- **centralité** : un fort PageRank signale un compte *central dans la structure*, pas un fraudeur. Les comptes « populaires » légitimes `W-10000…W-10004` en sont le contre-exemple parfait.

### 6.6 : anomalies, seuils et vérité terrain
Choisissez et **justifiez** des seuils, par exemple :

| Anomalie | Règle |
|---|---|
| `shared_device` | appareil utilisé par **≥ 5** comptes (le bruit « famille » = 2 comptes) |
| `collector` | inDegree TRANSFERS_TO **≥ 20** **et** montant moyen < 100 MAD |
| `cycle` | appartient à un cycle de longueur 3 |
| `large_component` | composante connexe de taille anormale (à calibrer avec la distribution de `ccSizes`) |

Ensuite, chargez `/home/data/data/fraud_ground_truth.json` dans le driver (`json.load`) et calculez pour chaque type les **vrais positifs, faux positifs et faux négatifs**. Les comptes populaires (8 % des P2P) remontent comme collecteurs si on ne filtre que sur le degré. C'est justement le **faux positif attendu**, et le critère « petits montants » l'élimine. Montrez les deux versions dans le rapport.

### 6.7 : restitution
```python
anomalies = (shared_df.select(F.col("device_id").alias("entity_id"), F.lit("shared_device").alias("anomaly_type"), ...)
             .unionByName(collectors_df ...).unionByName(cycles_df ...))
anomalies.write.mode("overwrite").partitionBy("anomaly_type").parquet(f"{LAKE}/gold/graph_analysis/")
```
Pour la visualisation, `networkx` et `matplotlib` sont déjà installés dans Jupyter :
```python
import networkx as nx, matplotlib.pyplot as plt
sub = edges.filter("dst = 'D-SHARED01' OR src IN ('W-91001','W-91002','W-91003')").toPandas()
G = nx.from_pandas_edgelist(sub, "src", "dst", edge_attr="relationship", create_using=nx.DiGraph)
colors = ["red" if n.startswith("D-") else "skyblue" for n in G.nodes]
plt.figure(figsize=(10, 8)); nx.draw_networkx(G, node_color=colors, font_size=7, arrows=True)
plt.title("Sous-graphe suspect : D-SHARED01 + cycle W-91001→W-91002→W-91003")
plt.savefig("/home/work/work/subgraph.png", dpi=150)
```
Métriques pour le tableau de bord conformité : nombre de cas par type, comptes par appareil (max et p99), top collecteurs, nombre de cycles et précision par rapport à la vérité terrain.

---

## Rendu final : liste de contrôle

- [ ] `README.md` : versions (Spark 3.5.1 / Scala 2.12 / Python 3.x / Kafka 3.7 / Delta 3.2.0 / GraphFrames 0.8.3-spark3.5-s_2.12), `docker compose up -d --build`, création du topic, commandes producteur / spark-submit / spark-shell.
- [ ] Notebooks / scripts : `partie1..3.ipynb`, `partie4.py`, `partie5.py`, `partie6_graphframes.ipynb`, `graphx_analysis.scala`, `common.py`, `schemas.py`.
- [ ] Captures : Master UI (2 Workers), DAG et stages des parties 2 et 3, `explain(True)`, console avec plusieurs micro-batches, `mc ls --recursive local/lake/`, `DESCRIBE HISTORY`, `kafka-consumer-groups --describe`, et pour la partie 6 : modèle du graphe, motif, résultat GraphX, liste des cas suspects, comparaison des degrés, exports Parquet.
- [ ] Rapport PDF de 10 pages maximum, soit environ 1 page par partie plus les annexes de captures.
- [ ] `.gitignore` : `.ipynb_checkpoints/`, `data/data/transactions_history.jsonl` (régénérable), `__pycache__/`.
- [ ] Soutenance : préparez un script de démo (producteur, puis `partie5.py`, puis la console, puis MinIO, puis le graphe) et répétez-le une fois de bout en bout.
