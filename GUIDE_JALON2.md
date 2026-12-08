# Guide pas à pas : Jalon 2 (parties 4, 5 et 6)

Échéance : **20/12/2026** (+ soutenance de 10 min).
Tous les fichiers sont prêts et ont été testés sur ce cluster le 08/12/2026 :

| Fichier (`work/work/`) | Partie | Comment le lancer |
|---|---|---|
| `partie4.py` | 4 : Structured Streaming | `python3` dans le conteneur `jupyter` (terminal) |
| `partie5.py` | 5 : pipeline Bronze → Silver → Gold | `python3` dans le conteneur `jupyter` (terminal) |
| `partie5_controle.ipynb` | 5 : contrôle, Delta, reprise | JupyterLab, **pendant** que `partie5.py` tourne |
| `partie6_graphframes.ipynb` | 6 : GraphFrames (PySpark) | JupyterLab |
| `graphx_analysis.scala` + `graphx.conf` | 6 : GraphX (Scala) | `spark-shell` dans le conteneur `jupyter` |
| `common.py` | toutes | `get_spark(..., cores_max=N)` limite les cœurs d'une application |

> **Pourquoi des scripts `.py` pour les parties 4 et 5 ?** Le sink `console` écrit sur la sortie standard du **driver**, pas dans la cellule d'un notebook. En lançant le script avec `python3` dans un terminal, les micro-batches s'affichent directement à l'écran, ce qui donne des captures nettes. Ctrl+C arrête proprement.

Toutes les commandes ci-dessous sont à taper dans **PowerShell**, depuis `C:\sahlpay`.

---

## Étape 0 : préparer la session de travail

### 0.1 Démarrer l'environnement
```powershell
cd C:\sahlpay
```
```powershell
docker compose up -d
```
```powershell
docker compose ps
```
Les 6 services doivent être `Up` : kafka, minio, spark-master, spark-worker-1, spark-worker-2, jupyter. Vérifie http://localhost:8080 : **2 Workers, 4 cœurs**.

### 0.2 Ouvrir 3 fenêtres
- **Terminal T1** : le producteur (il tourne pendant toutes les parties 4 et 5).
- **Terminal T2** : `partie4.py` puis `partie5.py`.
- **Navigateur** : JupyterLab (http://localhost:8888), Spark UI (http://localhost:4040), MinIO (http://localhost:9001).

### 0.3 La règle des cœurs (cause n°1 des blocages)
Le cluster a 4 cœurs. Une application Spark sans limite les prend **tous**, et la suivante reste `WAITING` (« Initial job has not accepted any resources »). Les fichiers sont donc réglés ainsi :

| Application | Cœurs |
|---|---|
| `partie4.py` | 4 (seule) |
| `partie5.py` | 3 |
| `partie5_controle.ipynb` | 1 (en même temps que partie5) |
| `partie6_graphframes.ipynb` | 2 |
| GraphX `spark-shell` | 2 (en même temps que le notebook partie 6) |

Avant chaque étape, regarde http://localhost:8080 : aucune application d'une étape précédente ne doit rester « Running ».

### 0.4 Raccourci pour lister le lac MinIO
Cette commande servira plusieurs fois (capture `mc ls --recursive local/lake/` exigée par le sujet) :
```powershell
docker run --rm --network sahlpay_default --entrypoint /bin/bash heyvaldemar/minio-client:2025.8.13 -c "mc alias set local http://minio:9000 minioadmin minioadmin > /dev/null && mc ls --recursive local/lake/"
```

---

## Partie 4 : Structured Streaming depuis Kafka

### Ce qu'il faut comprendre
- **Table infinie** : Spark voit le topic Kafka comme une table à laquelle des lignes s'ajoutent sans fin. Tu écris une requête *comme si c'était une table normale* (`select`, `groupBy`…), et Spark l'exécute **de façon incrémentale** à chaque *trigger*. C'est le modèle **source → transformation → sink**.
- **Micro-batch** (`trigger(processingTime="10 seconds")`) : toutes les 10 s, Spark lit les nouveaux offsets Kafka et traite ce petit lot. On obtient une latence de l'ordre de la seconde et une garantie exactly-once.
- **Continuous** (`trigger(continuous="1 second")`) : chaque ligne est traitée dès son arrivée, avec une latence de l'ordre de la milliseconde. En contrepartie, la garantie n'est que **at-least-once**, et seules les opérations de type `map`/`filter` sont permises (pas d'agrégation, pas de jointure).
- **Modes de sortie** :
  - `append` : seulement les nouvelles lignes, définitives ;
  - `update` : seulement les lignes de résultat qui ont changé ;
  - `complete` : toute la table de résultat, à chaque batch (uniquement pour les agrégations).
- **Watermark** : `withWatermark("event_time", "10 minutes")` dit à Spark : « j'accepte jusqu'à 10 min de retard ». Le watermark vaut `max(event_time vu) − 10 min`. Un événement dont `event_time` est **antérieur au watermark** est **écarté** par les opérateurs à état, et l'état des vieilles fenêtres est purgé (sinon la mémoire grossirait sans fin).

### 4.1 Lancer le producteur (T1)
```powershell
docker exec -it jupyter python3 /home/data/producer.py --mode kafka --rate 20 --out /home/data/data --bootstrap kafka:9092
```
Il publie environ 20 événements par seconde dans le topic `transactions`. Laisse-le tourner.

### 4.2 Lancer la partie 4 (T2)
```powershell
docker exec -it -w /home/work/work jupyter python3 partie4.py
```
Le script lance 5 requêtes dans la même application :

| Requête | Question du sujet | Sink / mode |
|---|---|---|
| `raw_console` | Q1-Q3 : lecture Kafka + `from_json` avec le schéma de la partie 3 | console, `append` |
| `bronze_raw` | Q4 : messages bruts en JSON dans `lake/bronze/transactions_raw/` | fichiers JSON + checkpoint `checkpoints/bronze_raw/` |
| `city_status` | Q5 : nombre par ville × statut | console, `complete` |
| `watermark_demo` | Q6 : fenêtres de 5 min + watermark de 10 min | console, `update` |
| `late_events` | Q6 : affiche les événements arrivés avec plus de 10 min de retard | console, `append` |

Laisse tourner **3 à 4 minutes**.

### 4.3 Ce qu'il faut capturer 📸
1. **Plusieurs micro-batches successifs** (`Batch: 3`, `Batch: 4`…) de `raw_console` et de `city_status`.
2. Les lignes de log `[WATERMARK] batch=… watermark=… lignes_ecartees_par_watermark=…`. Elles sont aussi enregistrées dans `work/work/logs/partie4_watermark.log`.
3. Un tableau de `late_events` (colonne `retard_s` > 600).
4. Les fichiers Bronze : lance la commande 0.4 et repère `bronze/transactions_raw/part-….json`.
5. La Spark UI (http://localhost:4040) → onglet **Structured Streaming** : courbes *Input Rate* / *Process Rate*.

Arrête avec **Ctrl+C** dans T2. **Le producteur continue de tourner dans T1.**

### 4.4 Q6 : l'exemple tiré des logs (run du 08/12, `captures/partie4/P4_Q6_watermark_retard.txt`)
- `late_events` affiche `TX-00001085 | Meknes | event_time = 09:40:28 | kafka_ts = 09:55:23 | retard_s = 895` : l'événement arrive **≈ 15 min** après s'être produit (téléphone hors réseau).
- Il appartient à la fenêtre de 5 min `[09:40, 09:45)`. Au batch 7, le listener indique `watermark=09:45:19 lignes_ecartees_par_watermark=2`.
- La fin de sa fenêtre (09:45:00) est **≤ watermark** : la fenêtre est déjà finalisée et son état a été purgé. L'événement est donc **ignoré** et compté dans `numRowsDroppedByWatermark`.
- Contre-exemple : `TX-00000735` (811 s de retard, `event_time` 09:40:58) est arrivé au batch 1, quand le watermark ne valait que 09:44:20. Sa fenêtre était encore ouverte, il a donc été **accepté**.

**Règle exacte** : pour une agrégation fenêtrée, un événement est écarté dès que **la fin de sa fenêtre ≤ watermark** (`max(event_time) − 10 min`). Avec 15 min de retard, `event_time + 5 min ≤ maintenant − 10 min` : un tel événement est **toujours écarté**. Entre 10 et 15 min de retard, cela dépend de sa position dans la fenêtre.

> Nuance à écrire : en mode `complete` (Q5), Spark garde **tout** l'état, donc le watermark n'y a aucun effet. C'est pour cela que la démonstration se fait sur une agrégation fenêtrée en mode `update`.

---

## Partie 5 : pipeline de production Spark–Kafka

### Ce qu'il faut comprendre
| Étape | Ce que fait le code | Pourquoi |
|---|---|---|
| 1. Dédoublonnage | `withWatermark("event_time","10 minutes").dropDuplicatesWithinWatermark(["tx_id","status"])` | Le producteur réémet ~2 % de messages. `dropDuplicates(["tx_id","status"])` seul garderait chaque clé en mémoire **pour toujours**. La version *WithinWatermark* (Spark 3.5) purge l'état grâce au watermark. |
| 2. Enrichissement | jointure **stream-static** (left) avec `merchants` diffusé (`broadcast`) + `amount_band` en `when/otherwise` | Le référentiel est petit et statique. Le *left join* garde les P2P, qui n'ont pas de commerçant. |
| 3. Silver | Parquet `partitionBy("city","date")` + checkpoint | Le sink fichier est **idempotent** : son journal `_spark_metadata` liste les batches commités. |
| 4a. Tumbling | `window(event_time, "10 minutes")` par ville | Fenêtres fixes sans chevauchement. |
| 4b. Sliding | `window(event_time, "10 minutes", "5 minutes")` | Chaque événement appartient à 2 fenêtres. Le taux de rejet est lissé. |
| 4c. Session | `session_window(event_time, "5 minutes")` par `device_id` | La fenêtre se ferme après 5 min d'inactivité de l'appareil. |
| 5. Gold Delta | `foreachBatch` + `MERGE` sur (`window_start`, `city`) | Mode `update` = valeurs à jour toutes les minutes. Le MERGE est **idempotent** : un batch rejoué réécrit les mêmes valeurs. Delta ajoute le journal transactionnel `_delta_log` et l'historique. |

Chaque requête a **sa propre source Kafka et son propre checkpoint** (`lake/checkpoints/silver/`, `gold_kpi_city_10min/`, etc.).

### 5.1 Lancer le pipeline (T2, le producteur tourne toujours dans T1)
```powershell
docker exec -it -w /home/work/work jupyter python3 partie5.py
```
Au premier démarrage, le pipeline lit le topic **depuis le début** (`startingOffsets=earliest`) : les premiers batches sont donc gros (3 000 lignes maximum par batch, `maxOffsetsPerTrigger`). Le listener affiche une ligne par micro-batch :
```
[09:21:03] silver   batch=2  lignes=2151  debit=138 l/s  duree=15607 ms  watermark=…  ecartees_watermark=15  offsets={'transactions': {'2': 2800, '1': 2622, '0': 2725}}
[GOLD tumbling] batch=2 : 28 lignes fusionnées dans s3a://lake/gold/kpi_city_10min/
```
Ces lignes sont aussi dans `work/work/logs/partie5_progress.log` : ce sont tes **mesures de débit et de latence** pour le rapport.

**Laisse tourner au moins 20 minutes.** Les sessions par appareil n'apparaissent qu'une fois closes (5 min d'inactivité) puis dépassées par le watermark (10 min).

### 5.2 Contrôler les résultats (JupyterLab)
Ouvre `work/partie5_controle.ipynb` et exécute les cellules jusqu'à la section 6. Le notebook n'utilise qu'1 cœur.
- **Silver** : nombre de lignes, **0 doublon** `(tx_id, status)`, partitions `city/date`, catégories de commerçants.
- **Latence** (médiane, p95, p99) et **débit** moyen par requête.
- **Gold** : la table `kpi_city_10min` 📸 et son **`DESCRIBE HISTORY`** 📸 (version 0 = `WRITE`, puis une version `MERGE` par minute).
- Taux de rejet glissant et sessions par appareil.

> 💡 À commenter : `D-SHARED01` (l'appareil partagé par 25 comptes) n'apparaît **jamais** dans les sessions closes. Son activité ne s'arrête jamais 5 min, donc sa session ne se ferme pas. Une session « sans fin » est en soi un signal inhabituel, qu'on retrouvera dans le graphe.

### 5.3 Preuve de reprise après arrêt (Q6)
Suis le protocole de la section 6 du notebook, en faisant une capture à chaque étape :
1. Cellule **AVANT** (pipeline en marche) 📸 : nombre de lignes Silver, 0 doublon, dernier fichier `checkpoints/silver/offsets/N` et lag par partition.
2. **Ctrl+C** dans T2. Le pipeline termine son micro-batch en cours puis s'arrête (« requête silver arrêtée »).
3. Attends **2 minutes** (le producteur continue). Relance la cellule **AVANT** : la Silver est figée et le **lag Kafka grandit** (≈ 2 400 messages).
4. Relance la même commande `partie5.py` dans T2. Le 1er batch `silver` lit **exactement** à partir des offsets du checkpoint (gros batch d'environ 2 400 lignes) 📸.
5. Cellule **APRÈS** 📸 : la Silver a augmenté, il y a toujours **0 doublon**, et le fichier d'offsets est passé à `N+1`.

Résultat du test du 08/12 :

| | Lignes Silver | Doublons | Fichier d'offsets | Offsets (p0 / p1 / p2) |
|---|---|---|---|---|
| Avant | 27 477 | 0 | `offsets/35` | 9624 / 9049 / 9642 |
| Après | 28 041 | 0 | `offsets/36` | 9813 / 9256 / 9827 |

### 5.4 Consumer groups (capture obligatoire)
```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
```
```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sahlpay-silver
```
Ce qu'il faut expliquer :
- Les groupes `sahlpay-silver-…`, `sahlpay-gold-tumbling-…` sont créés par Spark (option `groupIdPrefix`). Un nouveau groupe est créé **à chaque démarrage**, et aucun n'a d'offset commité : **Structured Streaming ne commite pas ses offsets dans Kafka**. La source de vérité est le **checkpoint**.
- Le groupe **`sahlpay-silver`** est alimenté par le listener de `partie5.py`, qui y recopie les offsets du checkpoint après chaque batch (pratique courante pour superviser le lag avec les outils Kafka). Son `CURRENT-OFFSET` est donc **égal** aux offsets du dernier fichier `checkpoints/silver/offsets/N`, et `LAG = LOG-END-OFFSET − CURRENT-OFFSET`. C'est la comparaison demandée par le sujet.

Tu peux aussi lire le fichier d'offsets brut :
```powershell
docker run --rm --network sahlpay_default --entrypoint /bin/bash heyvaldemar/minio-client:2025.8.13 -c "mc alias set local http://minio:9000 minioadmin minioadmin > /dev/null && mc ls local/lake/checkpoints/silver/offsets/ && mc cat local/lake/checkpoints/silver/offsets/0"
```

### 5.5 Capture du lac
Lance la commande 0.4 📸 : on doit voir `bronze/transactions_raw/`, `silver/transactions_clean/city=…/date=…/`, `gold/kpi_city_10min/_delta_log/` et `checkpoints/`.

### 5.6 Exactly-once (pour le rapport)
Trois conditions réunies :
1. **Source rejouable** : Kafka conserve les messages, et Spark sait relire n'importe quel offset.
2. **Checkpoint (write-ahead log)** : avant de traiter le batch N, Spark écrit dans `offsets/N` les offsets qu'il va lire. Après l'écriture, il écrit `commits/N`. Après une panne, un batch présent dans `offsets/` mais absent de `commits/` est **rejoué avec exactement les mêmes offsets**. L'état (dédoublonnage, fenêtres) est versionné dans `state/`.
3. **Sink idempotent ou transactionnel** :
   - Parquet : le journal `_spark_metadata` ignore un batch déjà commité ;
   - Delta : `_delta_log` est transactionnel, et le MERGE est idempotent par clé.

Le **sink console** n'a ni journal ni transaction : un batch rejoué est affiché une seconde fois. Il est donc au mieux *at-least-once*, et ne sert qu'au débogage.

**Avant la partie 6 : Ctrl+C dans T2 (pipeline) et dans T1 (producteur)**, pour libérer les cœurs.

---

## Partie 6 : graphes avec GraphFrames et GraphX

### Ce qu'il faut comprendre
- **Modèle** : 3 types de sommets (`wallet` W-…, `device` D-…, `merchant` M-…) et 3 types d'arêtes orientées, agrégées par couple (`nb_tx`, `montant_total`, `first_seen`, `last_seen`) :
  - `USES_DEVICE` : wallet → device ;
  - `PAYS` : wallet → merchant ;
  - `TRANSFERS_TO` : wallet → wallet.
- **Source** : la couche Silver, en union de l'historique (partie 3) et du flux (partie 5). Le producteur est déterministe (`seed 42`) : le flux rejoue les mêmes `tx_id`, et le dédoublonnage sur `(tx_id, status)` les fusionne.
- **GraphFrames** : API DataFrame (PySpark), id de type `String`, motifs déclaratifs `find("(a)-[e]->(b); …")`.
- **GraphX** : API RDD (Scala), `VertexId` de type `Long` obligatoire, algorithmes (`degrees`, `connectedComponents`, `pageRank`, Pregel).

### 6.1 à 6.3 et 6.6 à 6.7 : notebook GraphFrames
Ouvre `work/partie6_graphframes.ipynb` et exécute les cellules **jusqu'à la cellule « ⏸ Pause »**. Résultats obtenus au test :

| Contrôle | Résultat |
|---|---|
| Sommets | 1 120 wallets, 1 266 devices, 300 merchants |
| Arêtes | 9 717 PAYS, 3 318 TRANSFERS_TO, 1 301 USES_DEVICE, **0 orpheline** |
| Appareils partagés | `D-SHARED01` : **25 comptes** (300 paires). Bruit : 11 appareils familiaux à 2 comptes |
| Cycles de longueur 3 | **15** : les 5 injectés (51 à 75 transferts, ≈ 300 000 MAD chacun) + 10 triangles fortuits (3 transferts) |
| Collecteurs | `W-92000` (40 émetteurs, 49,5 MAD en moyenne), `W-92100` (38). Comptes populaires `W-10000…W-10004` : 49 à 61 émetteurs, mais ≈ 500 MAD |
| Composantes | 1 géante (995 comptes), collecteur + payeurs (41 et 39), 5 cycles (3) |

Seuils retenus (justifiés dans le notebook) :

| Règle | Seuil |
|---|---|
| `shared_device` | ≥ 5 comptes |
| `collector` | ≥ 20 émetteurs **et** montant moyen < 100 MAD |
| `cycle` | ≥ 6 transferts sur le cycle |
| `isolated_component` | 3 à 100 comptes hors composante géante |

La cellule « vérité terrain » calcule VP / FP / FN, précision et rappel. Elle montre aussi les variantes naïves :
- « degré seul » : les 5 comptes populaires deviennent des faux positifs ;
- « tout triangle » : les 10 triangles fortuits deviennent des faux positifs.

C'est exactement la discussion « **centralité ≠ fraude** » demandée.

Exports :
- `lake/gold/graph/vertices|edges/` : entrée de GraphX ;
- `lake/gold/graph_analysis/anomalies/anomaly_type=…/` : partitionné par type ;
- `lake/gold/graph_analysis/dashboard_metrics/` : métriques du tableau de bord ;
- figures `work/work/figures/partie6_subgraphe_suspect.png` et `partie6_anomalies_par_type.png`.

### 6.4 GraphX en Scala (pendant la pause du notebook)
Dans T2 :
```powershell
docker exec -it -w /home/work/work jupyter /opt/spark/bin/spark-shell --name SahlPay-P6-GraphX --properties-file graphx.conf -i graphx_analysis.scala
```
- `graphx.conf` contient le master, 2 cœurs, l'accès MinIO et `hadoop-aws` (aucune autre dépendance : GraphX est inclus dans Spark).
- Le script :
  1. lit les mêmes tables Parquet ;
  2. attribue à chaque sommet un **VertexId Long stable** (rang alphabétique de l'id, `zipWithIndex`) ;
  3. construit `Graph(verticesRDD, edgesRDD)` ;
  4. extrait le sous-graphe `TRANSFERS_TO` ;
  5. calcule `degrees`, `connectedComponents` et `pageRank`, en chronométrant chaque étape ;
  6. écrit `lake/gold/graph/graphx_metrics/` et `graphx_timings/`, puis se termine seul.

Capture 📸 : le top 10 PageRank et la distribution des composantes. Lors du run final (cluster partagé avec le notebook), `pageRank` a pris 31,5 s, `connectedComponents` 5,2 s et `degrees` 2,2 s.

### 6.5 Comparaison (retour au notebook, cellules après la pause)
- **Degrés** : 0 écart entre GraphX et GraphFrames sur les mêmes comptes. Les composantes forment la même partition 📸.
- Tableau des temps des deux outils. Lors du run final, `degrees` a pris 2,2 s avec GraphX contre 7,0 s avec GraphFrames, et `connectedComponents` 5,2 s contre 35,3 s. Le surcoût de GraphFrames vient de la planification DataFrame, des allers-retours Python ↔ JVM et des checkpoints. En contrepartie, GraphFrames est plus simple pour les motifs.
- Évaluation contre la vérité terrain (run final) : précision et rappel de 1,0 pour les 4 règles. Les variantes naïves donnent 5 faux positifs (« degré seul ») et 173 (« tout triangle »). Lors d'un run plus court, le rappel de `isolated_component` valait 0,979, car 2 payeurs de `W-92100` n'avaient encore fait aucun virement et étaient donc absents du graphe.
- **PageRank** : le top 5 est constitué des comptes **populaires légitimes** (`W-10003`, `W-10002`…), avant les collecteurs. C'est la preuve qu'un fort score de centralité décrit une **position dans la structure** et non une fraude.

---

## Récapitulatif des captures obligatoires (Jalon 2)

| Capture | Où | Fichier produit (run du 08/12) |
|---|---|---|
| Sink console avec plusieurs micro-batches | T2 pendant `partie4.py` | `captures/partie4/P4_raw_console_microbatches.png` |
| Fichiers JSON Bronze | commande 0.4 | `captures/partie4/P4_bronze_mc_ls.png` |
| Watermark (Q6) | journal du listener | `captures/partie4/P4_Q6_watermark_retard.png` |
| `mc ls --recursive local/lake/` : Bronze, Silver et Gold | commande 0.4 après la partie 5 | `captures/partie5/P5_mc_ls_lake.png` (+ `_full.txt`) |
| `DESCRIBE HISTORY` de la table Gold | `partie5_controle.ipynb` | `captures/partie5/P5_describe_history.png` |
| Reprise : avant / après, 0 doublon, offsets | `partie5_reprise.py` + T2 | `captures/partie5/P5_reprise_protocole.png`, `P5_checkpoint_offsets.png` |
| `kafka-consumer-groups.sh --describe` | commande 5.4 | `captures/partie5/P5_kafka_consumer_groups.png` |
| Modèle du graphe (schémas sommets / arêtes) | notebook partie 6, section 6.2 | `captures/partie6/P6_modele_graphe.png` |
| Motif GraphFrames (appareil partagé ou cycle) | notebook partie 6, section 6.3 | `captures/partie6/P6_motif_appareil_partage.png`, `P6_motif_cycles_chaines.png` |
| Résultat d'un algorithme GraphX | sortie de `spark-shell` | `captures/partie6/P6_graphx_resultats.png` |
| Liste des cas suspects + vérité terrain | notebook partie 6, section 6.6 | `captures/partie6/P6_cas_suspects.png` |
| Comparaison des degrés | notebook partie 6, section 6.5 | `captures/partie6/P6_comparaison_degres.png` |
| Exports Parquet `gold/graph_analysis/` | commande 0.4 | `captures/partie6/P6_exports_parquet.png` |
| Sous-graphe suspect | `work/work/figures/` | `captures/partie6/partie6_subgraphe_suspect.png` |

Range-les dans `captures/partie4/`, `captures/partie5/` et `captures/partie6/`, comme pour le Jalon 1.

---

## Soutenance (10 min) : script de démo conseillé
1. (déjà démarré) `docker compose ps` + Spark Master UI : 2 Workers.
2. T1 : producteur. T2 : `partie5.py`. Montrer 2 ou 3 lignes du listener.
3. Spark UI → onglet Structured Streaming (débit).
4. Notebook de contrôle : Gold + `DESCRIBE HISTORY`.
5. Ctrl+C puis relance : le gros premier batch prouve la reprise.
6. Notebook partie 6 (déjà exécuté) : motif `D-SHARED01`, cycles, tableau VP/FP, sous-graphe.
7. Conclusion : les limites (seuils calibrés sur des données simulées, centralité ≠ fraude, un analyste conformité valide chaque cas).

---

## Dépannage

| Symptôme | Cause / solution |
|---|---|
| Application `WAITING`, « Initial job has not accepted any resources » | Une autre application tient les cœurs : arrêter le noyau du notebook (`spark.stop()`) ou le script, puis vérifier http://localhost:8080. |
| La Spark UI d'une 2ᵉ application n'est pas accessible | Elle est sur le port 4041, qui n'est pas publié. Normal : seule la 1ʳᵉ application est sur 4040. |
| Erreur au redémarrage de `partie5.py` après une modification du code | Le checkpoint n'est pas compatible avec la nouvelle requête. Supprimer le checkpoint de la requête modifiée (voir ci-dessous) ou repartir de zéro. |
| `OutOfMemoryError` dans `connectedComponents` | Déjà corrigé : le notebook utilise `algorithm="graphx"`. |
| `C:/Program Files/Git/...: no such file` | La commande a été lancée dans Git Bash. Utiliser PowerShell. |

**Repartir de zéro pour les parties 4 et 5** (vide le flux et les checkpoints, sans toucher au Jalon 1) :
```powershell
docker run --rm --network sahlpay_default --entrypoint /bin/bash heyvaldemar/minio-client:2025.8.13 -c "mc alias set local http://minio:9000 minioadmin minioadmin > /dev/null && mc rm --recursive --force local/lake/checkpoints/ local/lake/bronze/transactions_raw/ local/lake/silver/transactions_clean/ local/lake/gold/kpi_city_10min/ local/lake/gold/rejection_rate_sliding/ local/lake/gold/device_sessions/"
```
```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic transactions
```
```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic transactions --partitions 3 --replication-factor 1
```
