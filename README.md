# IndustrialGuard — pipeline de streaming pour la détection d'attaques industrielles

Pipeline de données en temps réel construit sur le jeu de données **HAI 23.05** (banc d'essai de contrôle industriel, 86 capteurs/actionneurs, 1 mesure par seconde, attaques étiquetées).

Les mesures sont publiées dans Kafka, ingérées par Spark Structured Streaming, transformées en features temporelles (fenêtre de 60 s, pas de 1 s), puis scorées par un détecteur PCA entraîné sur le comportement normal.

## Architecture

```mermaid
flowchart TD
  subgraph Ingestion
    A[Source HAI<br/>CSV vers Parquet] --> B[Producer<br/>messages JSON] --> C[(Kafka<br/>topic hai-events)]
  end
  subgraph Streaming["Streaming Spark (en continu)"]
    D[Bronze<br/>Parquet brut] --> E[Features temporelles<br/>fenetres 60 s / pas 1 s] --> F[Score PCA<br/>et alertes]
  end
  subgraph Batch["Entrainement et calibration (a la demande)"]
    H[Entrainement normal<br/>hai-train1 a train3]
    I[Calibration normale<br/>hai-train4]
    J[Evaluation etiquetee<br/>hai-test1]
  end
  C --> D
  D --> E
  H --> I
  I -. modele + seuil .-> F
  F --> J
```

## Couches de données

| Couche | Contenu | Script | Sortie |
|---|---|---|---|
| Source | CSV HAI converti en Parquet typé | `prepare_hai_parquet.py` | `data/output/hai_test1_parquet` |
| Kafka | une mesure par message JSON, 1 partition (ordre garanti) | `producer_hai.py` | topic `hai-events` |
| Bronze | copie brute du flux, 88 colonnes, schéma explicite | `streaming_kafka.py` | `data/bronze/hai_test1_stream` |
| Silver | contrôles qualité (nulls, doublons, labels, infinis, continuité), tri par temps, partition par jour | `prepare_silver.py` | `data/silver/hai_test1` |
| Features temporelles | valeurs, deltas et statistiques (moyenne, écart-type, min, max) des 86 capteurs sur fenêtre de 60 s, pas de 1 s | `streaming_temporal_features.py` | `data/features/hai_pca_residual_stream` |
| Détection | erreur de reconstruction PCA, seuil calibré sur des données normales | `streaming_detect.py` | `data/alerts/hai_pca_residual` |
| Gold historique | statistiques de 6 capteurs sur fenêtres de 60 s, pas de 10 s | `streaming_gold_windows.py` | `data/gold/hai_test1_window_stats` |

## Structure du projet

```
IndustrialGuard_Streaming/
├── docker-compose.yml          broker Kafka (KRaft, port 9094)
├── requirements.txt
├── start_live.ps1              lance pipeline micro-batch + API + front
├── reset_live.ps1              remet à zéro la chaîne live (données, checkpoints, topics)
├── src/
│   ├── hai_schema.py           schéma unique (source de vérité)
│   ├── prepare_hai_parquet.py  CSV -> Parquet
│   ├── producer_hai.py         Parquet -> Kafka (chaîne historique, topic hai-events)
│   ├── streaming_kafka.py      Kafka -> Bronze (streaming Spark)
│   ├── prepare_silver.py       Bronze -> Silver (barrière qualité, batch)
│   ├── streaming_gold_windows.py   Bronze -> Gold (fenêtres glissantes + watermark)
│   ├── detection_common.py     constantes partagées de la détection
│   ├── train_pca_residual_detector.py entraînement + calibration normale
│   ├── streaming_temporal_features.py Silver -> features (calcul BATCH Spark, malgré le nom)
│   ├── streaming_detect.py     features -> alertes (streaming)
│   ├── evaluate_detection.py   évaluation (fenêtres et événements)
│   ├── run_live_demo.py        démo de bout en bout de la chaîne historique
│   │
│   ├── streaming_pipeline_live.py  PIPELINE LIVE micro-batch (foreachBatch)
│   ├── producer_hai_live.py    producer du pipeline live (topic industrialguard.live.events)
│   ├── prepare_silver_live.py  règles Silver partagées avec le pipeline live
│   ├── live_scorer.py          FeatureEngine (tampon 60 lignes) + Scorer PCA
│   ├── checkpoint_store.py     racine de checkpoint durable, contrôles, sauvegarde
│   ├── sink_ledger.py          ledger Kafka : un lot validé n'est jamais republié
│   ├── stream_monitor.py       retard (offsets, âge, silence) + alertes de supervision
│   ├── monitoring_api.py       routes /api/pipeline/*
│   ├── api_backend.py          API FastAPI (SSE /api/stream, incidents, métriques)
│   ├── alert_policy.py         lissage + persistance des alertes
│   ├── tune_alert_policy.py    calibration de la politique d'alerte
│   └── validate_*.py, diagnostic_silver.py   contrôles
├── frontend/                   interface Vite/React (http://localhost:5173)
├── tests/                      pytest (api, pipeline live, checkpoints, moniteur, détection)
└── data/                       données générées (ignorées par Git)
```

## Prérequis

- Python avec l'environnement virtuel du projet (`pip install -r requirements.txt`) ; PySpark 4.3.0 et `kafka-python` sont utilisés.
- Java 17 ou plus (testé avec JDK 23).
- Docker (pour Kafka).
- Windows uniquement : `winutils.exe` et `hadoop.dll` dans `C:\hadoop\bin`, avec la variable `HADOOP_HOME=C:\hadoop`.
- Les fichiers du jeu HAI dans `data/raw/industrial/hai/hai-23.05/` (`hai-train1.csv` à `hai-train4.csv`, `hai-test1.csv` et `label-test1.csv`).

## Mise en route

Depuis la racine du projet, avec l'environnement virtuel activé :

```powershell
# 1. Broker Kafka et topic (une seule partition pour garder l'ordre)
docker compose up -d
docker exec industrialguard-kafka /opt/kafka/bin/kafka-topics.sh --create --topic hai-events --bootstrap-server localhost:9094 --partitions 1 --replication-factor 1

# 2. Préparation de la source
python src\prepare_hai_parquet.py

# 3. Ingestion : Kafka -> Bronze (traite tout ce qui est dans Kafka puis s'arrête)
python src\producer_hai.py
python src\streaming_kafka.py --available-now
python src\validate_bronze.py

# 4. Silver
python src\prepare_silver.py
python src\validate_silver.py

# 5. (Optionnel) Gold historique : baseline 6 capteurs
python src\streaming_gold_windows.py --available-now
python src\validate_gold.py

# 6. Entraînement normal-only et calibration du seuil
python src\train_pca_residual_detector.py

# 7. Features temporelles et scoring PCA
python src\streaming_temporal_features.py      # calcul batch Spark (pas de mode streaming)
python src\streaming_detect.py --available-now

# 8. Évaluation
python src\evaluate_detection.py
```

### Démo temps réel

Un seul lanceur démarre la chaîne actuelle en continu (producer, Kafka vers Bronze, features temporelles, scoring PCA), suit l'avancement, s'arrête quand le flux est écoulé et lance l'évaluation. Il remet d'abord à zéro les sorties et checkpoints de streaming ainsi que le topic Kafka; Silver doit déjà exister.

```powershell
docker compose up -d
python src\run_live_demo.py
```

Durée : environ 5 minutes. Les journaux de chaque processus sont dans `data\logs\`. Prévoir environ 8 Go de RAM libres (4 processus Spark simultanés).

### Pipeline live micro-batch Kafka/Spark

Le lanceur `start_live.ps1` démarre le pipeline continu `src\streaming_pipeline_live.py`, l'API et le frontend. Il place par défaut checkpoints et état sous `%LOCALAPPDATA%\IndustrialGuard\checkpoints`, hors du dépôt, et refuse les emplacements volatils. Ce disque local n'est toutefois pas répliqué : pour une reprise après panne du disque, définissez `IG_CHECKPOINT_ROOT` vers un stockage durable/répliqué avant le lancement.

Les prédictions et le marqueur du lot sont publiés dans une transaction Kafka ; le topic compacté `industrialguard.live.predictions.batch-ledger` permet de reconnaître un lot déjà validé après un crash. Le broker Docker fourni est mono-nœud, adapté à la démonstration mais pas à la haute disponibilité.

Le moniteur expose le retard dans l'interface et l'API. `IG_MONITOR_DIR` doit être identique pour l'API et le pipeline ; `IG_ALERT_WEBHOOK` active en option les notifications externes. Le watchdog de l'API signale également l'arrêt ou le silence prolongé d'un pipeline live.

## Streaming : modes de sortie, fenêtres, watermark, checkpoints

| Sujet | Chaîne historique (`streaming_kafka.py`, `streaming_gold_windows.py`, `streaming_detect.py`) | Pipeline live (`streaming_pipeline_live.py`) |
|---|---|---|
| Mode de sortie | `append` partout ; `update` et `complete` ne sont pas utilisés | `foreachBatch` : pas d'`outputMode`, chaque lot est écrit par le code (Parquet, puis Kafka transactionnel, ledger, état) |
| Fenêtres | Gold : fenêtre **glissante** de 60 s, pas de 10 s (`window(timestamp, "60 seconds", "10 seconds")`). Pas de fenêtre fixe (tumbling) ni de fenêtre de session | Tampon **glissant de 60 lignes**, pas d'une ligne (≈ 1 s) : les 60 dernières lignes sont conservées d'un lot à l'autre. La fenêtre est comptée en lignes, pas en secondes : une seconde manquante est comptée (`missing_seconds`) mais n'élargit pas la fenêtre |
| Watermark | Gold uniquement : `withWatermark("timestamp", "30 seconds")` | Aucun : il n'y a pas d'agrégation Spark avec état. Tri par offset puis par horodatage, une ligne par seconde (la plus récente gagne), rejet de toute seconde `<=` à la dernière traitée, détection des retours en arrière (nouveau « run ») |
| Données en retard | Acceptées jusqu'à 30 s après la fin de la fenêtre | Ignorées (ou nouveau run si le recul dépasse le seuil de rewind) ; acceptable avec une seule partition ordonnée, à revoir si plusieurs sources |
| Checkpoint | Un dossier par job (`data/stream_checkpoint/...`) ; le job refuse de démarrer si sortie et checkpoint ne sont pas cohérents | Racine durable `IG_CHECKPOINT_ROOT` (par défaut `%LOCALAPPDATA%`, hors dépôt) + `pipeline_state.npz` versionné avec somme de contrôle ; refus des emplacements volatils, détection d'un trou de lots, `failOnDataLoss=true` |

Sessions Spark : chaque script crée sa propre `SparkSession` (`getOrCreate`), en `local[*]` pour les scripts batch et `local[2]` pour `streaming_pipeline_live.py` et `streaming_detect.py`. Il n'y a pas de fenêtre de session (`session_window`).

Limites : les checkpoints de la chaîne historique restent dans le dépôt (`data/stream_checkpoint`) ; le disque local du pipeline live n'est pas répliqué (voir plus haut) ; `reset_live.ps1` ne supprime que les dossiers `industrialguard_live*`.

## Choix techniques

- **Kafka en amont, une seule partition** : l'ordre des mesures est conservé. Il est nécessaire au watermark de la branche Gold et, dans le pipeline live, au tampon de 60 lignes et au rejet des secondes déjà traitées.
- **Schéma explicite et unique** (`hai_schema.py`) partagé par le producer, le streaming et les contrôles, plutôt qu'un schéma emprunté à un résultat batch.
- **Garde-fou checkpoint** : chaque job refuse de démarrer si sa sortie et son checkpoint ne sont pas dans un état cohérent (évite que Spark saute des batches sans erreur visible).
- **Silver validé par barrière qualité** : aucune écriture si un contrôle échoue ; la continuité temporelle est vérifiée sans `Window` (jointure avec la séquence théorique).
- **Fenêtres Gold sur le temps de l'événement** avec watermark de 30 s (branche `streaming_gold_windows.py` uniquement) : une fenêtre n'est écrite qu'une fois le watermark dépassé ; les toutes dernières fenêtres d'un flux fini peuvent donc ne pas être émises. Le pipeline live n'utilise pas `withWatermark()` (voir section suivante).
- **Apprentissage normal-only** : PCA ajusté sur `hai-train1` à `hai-train3`, avec une fenêtre de 60 s échantillonnée toutes les 10 s. Le seuil est calibré sans étiquette d'attaque sur `hai-train4` (environ 55 h). Il limite à la fois les épisodes d'alerte et leur durée.
- **Évaluation sur `hai-test1`** : le seuil brut de 0,2410 est calibré sans étiquette d'attaque sur `hai-train4`. La politique d'alerte (lissage 10 s, persistance 5 s, seuil 0,1919 sur le score lissé, `alert_policy.json`) est choisie sur `hai-test1` par `tune_alert_policy.py` : ses métriques sur ce jeu sont donc optimistes, puisqu'il sert à la fois à choisir et à mesurer.
- **Score** : erreur moyenne de reconstruction PCA après standardisation sur 516 features (86 valeurs brutes, 86 deltas et quatre statistiques temporelles par capteur).

## Résultats mesurés

Les contrôles suivants concernent le pipeline de données et l'ancien chemin Gold; ils ne constituent pas une validation bout en bout du nouveau scoring PCA en streaming.

| Contrôle | Résultat |
|---|---|
| Lignes Source, Bronze et Silver | 54 000 chacune, 0 doublon, 0 seconde manquante |
| Silver, partitions par jour | 28 799 et 25 201 lignes |
| Fenêtres Gold | 5 397, dont 5 391 complètes (toutes à 60 mesures) |
| Fenêtre Gold recalculée depuis Silver | écart de 0.0 |
| Démo temps réel vs batch | mêmes résultats d'évaluation |

### Candidat PCA normal-only

Seuil calibré sur `hai-train4` à **0,5 fausse alerte/h** (marge sous la cible opérationnelle de 1/h) et au plus 60 secondes d'alerte par heure :

| Mesure sur `hai-test1` | Valeur |
|---|---:|
| Événements détectés | 13 / 14 |
| Délai médian de détection | 26 s |
| Fausses alertes | 0,91 / h |
| AUC-ROC / PR-AUC | 0,947 / 0,626 |

Avec une calibration à 1 fausse alerte/h, le modèle détecte 14/14 événements mais produit 1,59 fausse alerte/h sur `hai-test1`; ce seuil n'est donc pas retenu. Le réglage à 0,5/h est le meilleur compromis mesuré pour la cible choisie, pas une garantie de production.

## Streaming PCA

Le chemin PCA calcule les features temporelles avec Spark, puis score les fenêtres dans `streaming_detect.py` :

```powershell
python src\streaming_temporal_features.py
python src\streaming_detect.py --available-now
```

`streaming_temporal_features.py` lit Silver avec `spark.read` et écrit en `errorifexists` : c'est un calcul batch (fenêtre de 60 lignes via `Window.rowsBetween`). Seul `streaming_detect.py` relit ensuite ces features en streaming.

Le lanceur `run_live_demo.py` démarre l'ingestion, le calcul des features (batch), puis le scoring PCA en streaming. Les alertes sont enregistrées dans `data/alerts/hai_test1_alerts`.

## Limites et suites

- Les métriques de la politique d'alerte sont mesurées sur le jeu qui a servi à la choisir (`hai-test1`) : elles surestiment la performance attendue sur de nouvelles données.
- Le taux d'épisodes/h peut masquer des alertes longues; suivre aussi les secondes ou fenêtres en alerte.
- Sous Windows, les messages `Failed to delete ... spark-...` à l'arrêt et `Erreur : le processus ... est introuvable` sont sans conséquence.
- Valider le PCA avec des blocs chronologiques normaux distincts et plusieurs événements d'attaque, puis mesurer la latence bout en bout Kafka → Bronze → features → scoring PCA → Parquet.
