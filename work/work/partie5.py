"""
Partie 5 : pipeline de production Spark <-> Kafka (Bronze -> Silver -> Gold).

Lancement (le producteur tournant dans un autre terminal) :
    docker exec -it -w /home/work/work jupyter python3 partie5.py
Arrêt propre : Ctrl+C. Une relance reprend exactement là où le checkpoint s'est arrêté.

Requêtes (une source Kafka chacune, un checkpoint chacune) :
  silver        dédoublonnage + watermark, jointure stream-static merchants, amount_band
                -> Parquet s3a://lake/silver/transactions_clean/ (partitionné city / date)
  gold_tumbling fenêtre tumbling 10 min par ville : nb transactions, montant total
                -> Delta s3a://lake/gold/kpi_city_10min/ (MERGE idempotent)
  gold_sliding  fenêtre glissante 10 min / 5 min par ville : taux de rejet
                -> Delta s3a://lake/gold/rejection_rate_sliding/ (MERGE idempotent)
  gold_sessions session_window (5 min d'inactivité) par device_id
                -> Delta s3a://lake/gold/device_sessions/ (append)

Un listener journalise débit / latence / watermark de chaque micro-batch et recopie
les offsets traités par "silver" dans le consumer group Kafka "sahlpay-silver"
(visible avec kafka-consumer-groups.sh --describe --group sahlpay-silver).
"""
import json
import os
import signal
import sys
import time
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import get_spark, LAKE
from schemas import tx_schema, merchant_schema

BOOTSTRAP = "kafka:9092"
TOPIC = "transactions"
CHK = f"{LAKE}/checkpoints"
LOG = "/home/work/work/logs/partie5_progress.log"
COMMIT_GROUP = "sahlpay-silver"

# 3 cœurs sur 4 : il en reste 1 pour le notebook de contrôle partie5_controle.ipynb
spark = get_spark("SahlPay-P5-Pipeline", cores_max=3)
spark.conf.set("spark.sql.shuffle.partitions", "4")   # nb de partitions de l'état (fixé au 1er démarrage)

merchants = spark.read.schema(merchant_schema).json(f"{LAKE}/ref/merchants/")
m = F.broadcast(merchants.select(
    "merchant_id", F.col("name").alias("merchant_name"),
    F.col("category").alias("merchant_category"),
    F.col("latitude").alias("merchant_lat"), F.col("longitude").alias("merchant_lon")))


def kafka_source(name):
    """Source Kafka rejouable. Au 1er démarrage on lit depuis le début du topic ;
    ensuite startingOffsets est ignoré : ce sont les offsets du checkpoint qui font foi."""
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 3000)
            .option("groupIdPrefix", f"sahlpay-{name}")     # nom lisible dans kafka-consumer-groups
            .load()
            .select(F.from_json(F.col("value").cast("string"), tx_schema).alias("t"),
                    F.col("timestamp").alias("kafka_ts"))
            .select("t.*", "kafka_ts"))


def clean(df):
    """1. Nettoyage : événements valides, watermark 10 min, doublons (tx_id, status) supprimés.
    dropDuplicatesWithinWatermark (Spark >= 3.5) = dropDuplicates(["tx_id","status"]) dont l'état
    est purgé grâce au watermark (un doublon arrive au plus quelques secondes après l'original)."""
    return (df.filter(F.col("tx_id").isNotNull() & F.col("event_time").isNotNull())
              .withWatermark("event_time", "10 minutes")
              .dropDuplicatesWithinWatermark(["tx_id", "status"]))


def amount_band(col):
    return (F.when(col < 50, "micro").when(col <= 2000, "standard").otherwise("eleve"))


# ---------------------------------------------------------------------------
# 1-2-3. Silver : nettoyé + enrichi (jointure stream-static) -> Parquet
# ---------------------------------------------------------------------------
silver_df = (clean(kafka_source("silver"))
             .join(m, F.col("payee_id") == F.col("merchant_id"), "left")   # P2P : pas de commerçant
             .drop("merchant_id")
             .withColumn("amount_band", amount_band(F.col("amount_mad")))
             .withColumn("date", F.to_date("event_time"))
             .withColumn("processing_ts", F.current_timestamp()))          # pour mesurer la latence

q_silver = (silver_df.writeStream.queryName("silver").format("parquet")
            .option("path", f"{LAKE}/silver/transactions_clean/")
            .option("checkpointLocation", f"{CHK}/silver/")
            .partitionBy("city", "date")
            .outputMode("append")
            .trigger(processingTime="30 seconds").start())


# ---------------------------------------------------------------------------
# Écriture Delta idempotente : MERGE sur la clé de la fenêtre.
# Si un micro-batch est rejoué après une panne, il réécrit les mêmes valeurs
# pour les mêmes clés : aucun doublon (sink idempotent).
# ---------------------------------------------------------------------------
def delta_exists(path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path.rstrip("/") + "/_delta_log")
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def upsert(path, keys, label):
    view = "src_" + label.split()[-1]

    def _write(batch_df, batch_id):
        n = batch_df.count()
        if n == 0:
            return
        if not delta_exists(path):
            batch_df.write.format("delta").mode("overwrite").save(path)
        else:
            cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            batch_df.createOrReplaceTempView(view)
            batch_df.sparkSession.sql(
                f"MERGE INTO delta.`{path}` t USING {view} s ON {cond} "
                f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        print(f"[{label}] batch={batch_id} : {n} lignes fusionnées dans {path}", flush=True)
        batch_df.orderBy(F.desc(keys[0]), keys[1]).show(5, truncate=False)
    return _write


# ---------------------------------------------------------------------------
# 4a + 5. Fenêtre tumbling 10 min par ville -> Gold Delta kpi_city_10min
#   nb_transactions = transactions arrivées à un état final (COMPLETED ou REJECTED)
#   montant_total   = somme des montants COMPLETED
# ---------------------------------------------------------------------------
tumbling = (clean(kafka_source("gold-tumbling"))
            .groupBy(F.window("event_time", "10 minutes"), "city")
            .agg(F.count("*").alias("nb_evenements"),
                 F.sum(F.col("status").isin("COMPLETED", "REJECTED").cast("int")).alias("nb_transactions"),
                 F.sum((F.col("status") == "COMPLETED").cast("int")).alias("nb_completed"),
                 F.sum((F.col("status") == "REJECTED").cast("int")).alias("nb_rejected"),
                 F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad"))), 2)
                  .alias("montant_total_mad"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"), "city", "nb_evenements",
                    "nb_transactions", "nb_completed", "nb_rejected", "montant_total_mad"))

q_tumbling = (tumbling.writeStream.queryName("gold_tumbling")
              .outputMode("update")
              .foreachBatch(upsert(f"{LAKE}/gold/kpi_city_10min/", ["window_start", "city"], "GOLD tumbling"))
              .option("checkpointLocation", f"{CHK}/gold_kpi_city_10min/")
              .trigger(processingTime="1 minute").start())

# ---------------------------------------------------------------------------
# 4b. Fenêtre glissante 10 min, pas de 5 min : taux de rejet REJECTED / total
# ---------------------------------------------------------------------------
sliding = (clean(kafka_source("gold-sliding"))
           .filter(F.col("status").isin("COMPLETED", "REJECTED"))
           .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.count("*").alias("total"),
                F.sum((F.col("status") == "REJECTED").cast("int")).alias("rejected"))
           .select(F.col("window.start").alias("window_start"),
                   F.col("window.end").alias("window_end"), "city", "total", "rejected",
                   F.round(F.col("rejected") / F.col("total"), 4).alias("taux_rejet")))

q_sliding = (sliding.writeStream.queryName("gold_sliding")
             .outputMode("update")
             .foreachBatch(upsert(f"{LAKE}/gold/rejection_rate_sliding/", ["window_start", "city"], "GOLD sliding"))
             .option("checkpointLocation", f"{CHK}/gold_rejection_rate_sliding/")
             .trigger(processingTime="1 minute").start())

# ---------------------------------------------------------------------------
# 4c. Session window par device_id : session close après 5 min d'inactivité.
#   Une session n'est émise (mode append) qu'une fois close ET dépassée par le
#   watermark : comptez ~15 min avant les premières lignes.
# ---------------------------------------------------------------------------
sessions = (clean(kafka_source("gold-sessions"))
            .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "device_id")
            .agg(F.count("*").alias("nb_evenements"),
                 F.sum((F.col("status") == "INITIATED").cast("int")).alias("nb_transactions"),
                 F.approx_count_distinct("payer_wallet").alias("nb_comptes"))
            .select("device_id",
                    F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
                    (F.col("s.end").cast("long") - F.col("s.start").cast("long")).alias("duree_s"),
                    "nb_evenements", "nb_transactions", "nb_comptes"))

q_sessions = (sessions.writeStream.queryName("gold_sessions").format("delta")
              .outputMode("append")
              .option("checkpointLocation", f"{CHK}/gold_device_sessions/")
              .trigger(processingTime="1 minute")
              .start(f"{LAKE}/gold/device_sessions/"))


# ---------------------------------------------------------------------------
# Listener : débit, latence, watermark + recopie des offsets dans un consumer group Kafka
# ---------------------------------------------------------------------------
class PipelineMonitor(StreamingQueryListener):
    def __init__(self):
        self.consumer = None

    def _commit(self, end_offsets):
        """Structured Streaming ne commite pas ses offsets dans Kafka (ils vivent dans le
        checkpoint). On les recopie, à titre de supervision, dans le groupe COMMIT_GROUP."""
        try:
            from kafka import KafkaConsumer, TopicPartition
            from kafka.structs import OffsetAndMetadata
            if self.consumer is None:
                self.consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=COMMIT_GROUP,
                                              enable_auto_commit=False)
            offsets = {TopicPartition(TOPIC, int(p)): OffsetAndMetadata(int(o), "")
                       for p, o in end_offsets.get(TOPIC, {}).items()}
            self.consumer.commit(offsets)
        except Exception as e:                                  # la supervision ne doit jamais
            print(f"[MONITOR] commit Kafka impossible : {e}", flush=True)   # bloquer le pipeline

    def onQueryStarted(self, event):
        print(f"[MONITOR] démarrage {event.name} id={event.id}", flush=True)

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        src = p["sources"][0]
        ops = p.get("stateOperators") or []
        dropped = sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)
        line = (f"[{datetime.utcnow():%H:%M:%S}] {p['name']:<14} batch={p['batchId']:<4} "
                f"lignes={p['numInputRows']:<5} debit={p.get('processedRowsPerSecond', 0):.0f} l/s "
                f"duree={p['durationMs'].get('triggerExecution', 0)} ms "
                f"watermark={p.get('eventTime', {}).get('watermark', '-')} "
                f"ecartees_watermark={dropped} offsets={src.get('endOffset')}")
        print(line, flush=True)
        with open(LOG, "a") as f:
            f.write(line + "\n")
        if p["name"] == "silver" and src.get("endOffset"):
            end = src["endOffset"]
            self._commit(json.loads(end) if isinstance(end, str) else end)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[MONITOR] arrêt {event.id} exception={event.exception}", flush=True)


os.makedirs(os.path.dirname(LOG), exist_ok=True)
spark.streams.addListener(PipelineMonitor())

print("Requêtes actives :", [q.name for q in spark.streams.active], flush=True)

# Arrêt propre : Ctrl+C lève seulement un drapeau ; on attend que chaque requête ait
# fini son micro-batch en cours avant de l'arrêter (pas de batch interrompu à moitié).
stop_requested = False


def _on_sigint(signum, frame):
    global stop_requested
    stop_requested = True


signal.signal(signal.SIGINT, _on_sigint)
signal.signal(signal.SIGTERM, _on_sigint)

while not stop_requested and spark.streams.active:
    time.sleep(2)

print("\nArrêt demandé : fin des micro-batches en cours puis arrêt (le checkpoint est conservé)…",
      flush=True)
for q in spark.streams.active:
    for _ in range(90):
        if not q.status["isTriggerActive"]:
            break
        time.sleep(1)
    q.stop()
    print(f"  requête {q.name} arrêtée", flush=True)
spark.stop()
sys.exit(0)
