"""
Partie 4 : Structured Streaming depuis Kafka.

Lancement (dans un terminal, le producteur tournant dans un autre) :
    docker exec -it -w /home/work/work jupyter python3 partie4.py

Les sinks "console" écrivent sur la sortie standard du driver : en lançant le
script avec python3 (et non dans un notebook), les micro-batches s'affichent
directement dans le terminal. Ctrl+C arrête proprement toutes les requêtes.

Requêtes lancées dans la même application :
  Q3  raw_console      flux parsé -> console (append)
  Q4  bronze_raw       flux brut JSON -> s3a://lake/bronze/transactions_raw/ (checkpoint dédié)
  Q5  city_status      nb d'événements par ville x statut -> console (complete)
  Q6  watermark_demo   fenêtres de 5 min avec watermark de 10 min -> console (update)
       + un listener qui journalise watermark et lignes rejetées (numRowsDroppedByWatermark)
"""
import json
import sys

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import get_spark, LAKE
from schemas import tx_schema

TRIGGER = "10 seconds"
WATERMARK_LOG = "/home/work/work/logs/partie4_watermark.log"

spark = get_spark("SahlPay-P4-Streaming")

# ---------------------------------------------------------------------------
# Q1 : source Kafka. Chaque message devient une ligne de la "table infinie"
#      (key, value binaire, topic, partition, offset, timestamp).
# ---------------------------------------------------------------------------
kafka_df = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "transactions")
            .option("startingOffsets", "latest")      # on démarre sur les nouveaux messages
            .option("maxOffsetsPerTrigger", 1000)
            .load())

# ---------------------------------------------------------------------------
# Q2 : value (bytes) -> string JSON -> colonnes typées avec le schéma de la partie 3
# ---------------------------------------------------------------------------
parsed = (kafka_df
          .select(F.col("value").cast("string").alias("json"),
                  "partition", "offset", F.col("timestamp").alias("kafka_ts"))
          .select(F.from_json("json", tx_schema).alias("t"), "partition", "offset", "kafka_ts")
          .select("t.*", "partition", "offset", "kafka_ts")
          # retard = heure d'arrivée dans Kafka - heure métier de l'événement
          .withColumn("retard_s", F.col("kafka_ts").cast("long") - F.col("event_time").cast("long")))

# ---------------------------------------------------------------------------
# Q3 : flux brut en console, mode append (seules les nouvelles lignes)
# ---------------------------------------------------------------------------
q_console = (parsed.select("tx_id", "type", "city", "status", "amount_mad",
                           "event_time", "kafka_ts", "retard_s", "partition", "offset")
             .writeStream.queryName("raw_console").format("console")
             .outputMode("append").option("truncate", False).option("numRows", 8)
             .trigger(processingTime=TRIGGER).start())

# ---------------------------------------------------------------------------
# Q4 : couche Bronze = messages Kafka tels quels (JSON), avec son propre checkpoint
# ---------------------------------------------------------------------------
q_bronze = (kafka_df.selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value",
                                "topic", "partition", "offset", "timestamp")
            .writeStream.queryName("bronze_raw").format("json")
            .option("path", f"{LAKE}/bronze/transactions_raw/")
            .option("checkpointLocation", f"{LAKE}/checkpoints/bronze_raw/")
            .outputMode("append")
            .trigger(processingTime="30 seconds").start())

# ---------------------------------------------------------------------------
# Q5 : nombre d'événements par ville et par statut, mode complete
#      (toute la table de résultat est réaffichée à chaque micro-batch)
# ---------------------------------------------------------------------------
q_counts = (parsed.groupBy("city", "status").count()
            .orderBy("city", "status")
            .writeStream.queryName("city_status").format("console")
            .outputMode("complete").option("numRows", 60)
            .trigger(processingTime=TRIGGER).start())

# ---------------------------------------------------------------------------
# Q6 : watermark de 10 minutes sur event_time.
#   En mode complete, Spark garde tout l'état : le watermark n'a aucun effet.
#   On le démontre donc sur une agrégation fenêtrée en mode update.
#   watermark = max(event_time vu) - 10 min ; tout événement dont event_time
#   est antérieur au watermark est écarté par l'opérateur à état.
# ---------------------------------------------------------------------------
q_wm = (parsed.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes").alias("fenetre"), "city").count()
        .select(F.col("fenetre.start").alias("debut"), F.col("fenetre.end").alias("fin"),
                "city", "count")
        .writeStream.queryName("watermark_demo").format("console")
        .outputMode("update").option("truncate", False).option("numRows", 20)
        .trigger(processingTime=TRIGGER).start())

# Événements très en retard (> 10 min) : affichés pour pouvoir les retrouver dans les logs
q_late = (parsed.filter("retard_s > 600")
          .select("tx_id", "status", "city", "event_time", "kafka_ts", "retard_s")
          .writeStream.queryName("late_events").format("console")
          .outputMode("append").option("truncate", False)
          .trigger(processingTime=TRIGGER).start())


# ---------------------------------------------------------------------------
# Listener : une ligne de log par micro-batch de watermark_demo
# ---------------------------------------------------------------------------
class WatermarkLogger(StreamingQueryListener):
    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        if p.get("name") != "watermark_demo":
            return
        ops = p.get("stateOperators") or [{}]
        ev = p.get("eventTime", {})
        line = (f"[WATERMARK] batch={p['batchId']} lignes={p['numInputRows']} "
                f"max_event_time={ev.get('max')} watermark={ev.get('watermark')} "
                f"lignes_ecartees_par_watermark={ops[0].get('numRowsDroppedByWatermark', 0)} "
                f"etat={ops[0].get('numRowsTotal', 0)}")
        print(line, flush=True)
        with open(WATERMARK_LOG, "a") as f:
            f.write(line + "\n")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


import os
os.makedirs(os.path.dirname(WATERMARK_LOG), exist_ok=True)
spark.streams.addListener(WatermarkLogger())

print("Requêtes actives :", [q.name for q in spark.streams.active], flush=True)
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nArrêt demandé : arrêt propre des requêtes…", flush=True)
finally:
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    sys.exit(0)
