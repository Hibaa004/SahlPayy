"""
Partie 5, Q6 : preuve de reprise après arrêt (à lancer à côté de partie5.py, 1 cœur).

    docker exec -w /home/work/work jupyter python3 partie5_reprise.py "AVANT arrêt"

Affiche : nombre de lignes Silver, nombre de doublons (tx_id, status), dernier
fichier checkpoints/silver/offsets/N et, par partition, l'offset du checkpoint, la
fin du log Kafka et le lag.
"""
import json
import sys
from datetime import datetime

from kafka import KafkaConsumer, TopicPartition
from common import get_spark, LAKE

label = sys.argv[1] if len(sys.argv) > 1 else "instantané"
started = datetime.utcnow()
spark = get_spark("SahlPay-P5-Reprise", cores_max=1)
spark.sparkContext.setLogLevel("ERROR")

jvm = spark._jvm
path = jvm.org.apache.hadoop.fs.Path(f"{LAKE}/checkpoints/silver/offsets")
fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
batches = sorted(int(s.getPath().getName()) for s in fs.listStatus(path) if s.getPath().getName().isdigit())
commits_path = jvm.org.apache.hadoop.fs.Path(f"{LAKE}/checkpoints/silver/commits")
commits = sorted(int(s.getPath().getName()) for s in fs.listStatus(commits_path) if s.getPath().getName().isdigit())
last = batches[-1]
offs = json.loads(spark.read.text(f"{LAKE}/checkpoints/silver/offsets/{last}").collect()[-1][0])["transactions"]

c = KafkaConsumer(bootstrap_servers="kafka:9092")
tps = [TopicPartition("transactions", p) for p in sorted(c.partitions_for_topic("transactions"))]
end = {tp.partition: o for tp, o in c.end_offsets(tps).items()}
c.close()

silver = spark.read.parquet(f"{LAKE}/silver/transactions_clean/")
n = silver.count()
dups = silver.groupBy("tx_id", "status").count().filter("count > 1").count()

print(f"===== {label} (lecture du checkpoint à {started:%H:%M:%S} UTC) =====")
print(f"Silver transactions_clean : {n} lignes | doublons (tx_id, status) : {dups}")
print(f"checkpoints/silver/offsets : batches {batches[0]}..{last} | commits : ..{commits[-1]}")
print(f"Contenu de offsets/{last} : {json.dumps(offs, sort_keys=True)}")
print(f"{'partition':>9} | {'checkpoint':>10} | {'fin log Kafka':>13} | {'lag':>5}")
for p in sorted(end):
    ck = int(offs[str(p)])
    print(f"{p:>9} | {ck:>10} | {end[p]:>13} | {end[p] - ck:>5}")
spark.stop()
