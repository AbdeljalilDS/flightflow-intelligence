# FlightFlow Intelligence ✈️
### Plateforme Big Data de Prédiction en Temps Réel des Retards de Vols Aériens
**Architecture Distribuée, Change Data Capture (CDC), HDFS, Spark ML & Inférence Streaming**

[![Docker Compose](https://img.shields.io/badge/Docker_Compose-12_Services-blue?logo=docker)](docker-compose.yml)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5.0-orange?logo=apachespark)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.5.0-black?logo=apachekafka)](https://kafka.apache.org/)
[![Debezium CDC](https://img.shields.io/badge/Debezium_CDC-PostgreSQL_WAL-red)](https://debezium.io/)
[![HDFS](https://img.shields.io/badge/Hadoop_HDFS-Replication_2-yellow?logo=apachehadoop)](https://hadoop.apache.org/)
[![MLflow](https://img.shields.io/badge/MLflow-Tracking-0194E2?logo=mlflow)](https://mlflow.org/)

---

## 📌 Présentation du Projet

**FlightFlow Intelligence** est une plateforme Big Data industrielle de bout en bout conçue pour surveiller, ingérer et prédire en temps réel les retards critiques du trafic aérien commercial américain (**$\ge 15$ minutes**, standard FAA).

### Points Forts de l'Ingénierie :
* **Ingestion Transactionnelle par CDC (Change Data Capture)** : Les programmations de vols sont insérées dans PostgreSQL Source ; **Debezium Connect** intercepte les mutations au niveau du journal binaire **WAL (`pgoutput`)** sans verrouiller les tables et les publie instantanément dans **Apache Kafka**.
* **Stockage Distribué HDFS ($r=2$)** : Cluster de stockage résilient avec **1 NameNode et 2 DataNodes physiques** avec volumes persistants distincts.
* **Moteur de Calcul Spark Standalone** : Cluster **1 Spark Master + 2 Spark Workers** dialoguant nativement avec HDFS.
* **Archivage Voie Froide Parquet** : Format colonnaire Apache Parquet compressé en Snappy et partitionné par compagnie aérienne (`airline`), réduisant l'espace disque de 80% et accélérant les requêtes Spark SQL via predicate pushdown.
* **Analyses Batch & Indicateurs de Ponctualité** : Calcul distribué de 5 dimensions analytiques Spark SQL et synchronisation directe dans la base de restitution PostgreSQL Sink (`public.batch_kpis`).
* **Machine Learning & MLOps** : Comparaison de 3 modèles Spark ML (`LogisticRegression`, `RandomForest`, `GBTClassifier`), tuning par validation croisée (`CrossValidator`) et registre d'expériences sous **MLflow**.
* **Inférence Streaming & Reprise sur Panne** : Spark Structured Streaming prédit en direct sur le topic Kafka avec gestion de `checkpointLocation` garantissant la tolérance aux pannes.
* **Restitution Interactive** : Tableau de bord **Streamlit** affichant le panneau d'affichage aéroportuaire en direct et la cartographie des routes aériennes.

---

## 🏗️ Topologie de l'Architecture Distribuée

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│ 1. INGESTION CDC TEMPS RÉEL (Voie Chaude)                                             │
│    • Simulateur de départs (Python)                                                    │
│    • PostgreSQL Source (Port 5435, wal_level=logical)                                  │
│    • Debezium Connect CDC (Port 8083, plugin pgoutput)                                 │
│    • Apache Kafka Broker (Port 9092, Topic: flight_cdc.public.flight_departures)       │
│    • Zookeeper (Port 2181)                                                             │
└───────────────────────────────────┬────────────────────────────────────────────────────┘
                                    │
                         Flux Kafka │
                                    ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│ 2. TRAITEMENT STREAMING & INFERENCE (Spark Structured Streaming)                       │
│    • Spark Master (Ports 8888 / 7077) + 2 Spark Workers (Ports 8081, 8082)             │
│    • Inférence micro-batch à haute fréquence (chargement du PipelineModel)             │
│    • Gestion des Checkpoints dans HDFS (reprise automatique sur incident)              │
│    • Écriture des scores et alertes dans PostgreSQL Sink (Port 5433)                   │
└───────────────────────────────────┬────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│ 3. RESTITUTION VISUELLE (Dashboard Streamlit : Port 8501)                              │
│    • Panneau d'affichage aéroportuaire en direct (Statuts : À l'heure vs Retard)       │
│    • Cartographie GPS des 322 aéroports et routes aériennes actives                   │
│    • Compteur de retards critiques et indicateurs de ponctualité                       │
└────────────────────────────────────────────────────────────────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────────────────┐
│ 4. VOIE FROIDE (HDFS & Batch MLflow)                                                   │
│    • HDFS NameNode (Ports 9870 / 9000) + 2 DataNodes physiques (dfs.replication = 2)   │
│    • Archivage de 5+ millions de vols en format Apache Parquet partitionné             │
│    • Analytics Spark SQL & Entraînement des 3 modèles Spark ML                         │
│    • Persistance des KPIs dans PostgreSQL Sink (public.batch_kpis)                     │
│    • Suivi des métriques et artefacts sous MLflow Tracking (Port 5000)                 │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 📂 Structure du Dépôt

Le projet respecte rigoureusement la structure modulaire exigée par la fiche de cadrage :

```
projet_bigdata/
├── docker-compose.yml              # Définition des 12 services du cluster distribué
├── .env.example                    # Modèle de variables d'environnement
├── .gitignore                      # Règles d'exclusion Git
├── Makefile                        # Commandes d'automatisation Linux / macOS
├── run.ps1                         # Script de gestion PowerShell pour Windows
├── README.md                       # Guide complet de déploiement et d'exploitation
├── infra/
│   ├── hadoop/                     # Configuration HDFS (réplication = 2, hadoop.env)
│   ├── debezium/                   # Configuration JSON du connecteur CDC PostgreSQL
│   ├── sql/                        # Schémas DDL (init_source.sql, init_sink.sql)
│   └── healthcheck.py              # Suite de tests et d'audit automatisée du cluster
├── ingestion/
│   ├── requirements.txt            # Dépendances Python pour l'ingestion
│   ├── download_flights_data.py    # Script d'acquisition et préparation du dataset BTS
│   ├── flight_producer_simulator.py# Rejeu en direct des départs de vols dans PostgreSQL
│   └── verify_kafka_stream.py      # Consommateur Kafka de validation avec console enrichie
├── batch/                          # [Semaine 2 & 3] Ingestion HDFS, Spark SQL & Spark ML
│   ├── ingest_to_hdfs.py           # Ingestion CSV/Kafka vers HDFS en Parquet partitionné
│   ├── spark_sql_analytics.py      # Calcul distribué des 5 KPIs Spark SQL & persistance Sink
│   ├── verify_hdfs_parquet.py      # Script d'audit HDFS (fsck, blocs, réplication=2)
│   └── demo_week2.py               # Orchestrateur du jalon intermédiaire complet
├── streaming/                      # [Semaine 3 & 4] Job PySpark Structured Streaming
├── dashboard/                      # [Semaine 4] Application interactive Streamlit
└── docs/                           # Rapports des livrables (Word, PDF, LaTeX et Markdown)
```

---

## ⚡ Guide d'Exécution Pas à Pas

### 1. Prérequis
* Docker Desktop installé avec **au moins 6 Go de RAM** alloués dans les paramètres Docker.
* Python 3.9+ installé localement.

### 2. Démarrer l'infrastructure complète (12 conteneurs)
```bash
# Avec le Makefile (Linux/macOS)
make up

# OU avec PowerShell (Windows)
.\run.ps1 up
```
Vérifier l'état des conteneurs :
```bash
docker compose ps
```
Tous les conteneurs doivent être à l'état `Up` ou `healthy`.

### 3. Installer les dépendances Python
```bash
pip install -r ingestion/requirements.txt
```

### 4. Télécharger et préparer les données BTS
```bash
# Génère les référentiels compagnies, aéroports (GPS) et les flux de vols
python ingestion/download_flights_data.py --batch-size 100000 --stream-size 5000
```

### 5. Enregistrer le connecteur Debezium CDC
```bash
# Sous Linux/macOS
make register-cdc

# OU sous Windows PowerShell
.\run.ps1 register-cdc
```
Vérifier que le statut retourne `"state": "RUNNING"`.

### 6. Lancer la simulation de streaming & vérifier Kafka
Dans un premier terminal, lancez le simulateur d'injections PostgreSQL :
```bash
python ingestion/flight_producer_simulator.py --delay 0.2
```

Dans un second terminal, écoutez le topic Kafka alimenté par Debezium :
```bash
python ingestion/verify_kafka_stream.py
```
Les départs de vols capturés en direct via WAL s'affichent instantanément dans votre console !

### 7. Auditer la santé du cluster
```bash
python infra/healthcheck.py
```
Le script vérifie automatiquement la présence des 2 DataNodes HDFS, des 2 Workers Spark, du statut de Debezium et du topic Kafka.

---

## 🚀 Jalon Semaine 2 : Ingestion HDFS & Analyses Batch Spark SQL

Le Jalon Semaine 2 valide l'intégration de la voie froide distribuée :

### 8. Ingestion & Archivage dans HDFS en Format Parquet
Le script charge les données, applique le typage strict et écrit les blocs dans HDFS au format **Apache Parquet compressé en Snappy**, partitionné par compagnie aérienne (`airline`) :
```bash
# Via Makefile
make week2-ingest

# OU via PowerShell
.\run.ps1 week2-ingest
```

### 9. Audit de Conformité HDFS & Facteur de Réplication ($r=2$)
Ce script exécute `hdfs fsck` et `hdfs dfsadmin -report` pour certifier que le cluster distribue bien les blocs sur **hdfs-datanode-1** et **hdfs-datanode-2** avec un facteur de réplication de 2 :
```bash
# Via Makefile
make week2-verify-hdfs

# OU via PowerShell
.\run.ps1 week2-verify-hdfs
```

### 10. Analyses Batch Spark SQL & Sauvegarde des KPIs
Exécute 5 requêtes analytiques distribuées pour extraire les connaissances sur les retards et synchronise les résultats dans la table `public.batch_kpis` de PostgreSQL Sink :
```bash
# Via Makefile
make week2-analytics

# OU via PowerShell
.\run.ps1 week2-analytics
```

### 11. Démonstration Intermédiaire Complète (Jalon Semaine 2)
Pour exécuter l'ensemble de la chaîne de bout en bout en une seule commande :
```bash
# Via Makefile
make week2-demo

# OU via PowerShell
.\run.ps1 week2-demo
```
**Flux validé** : `PostgreSQL Source` $\rightarrow$ `Debezium CDC` $\rightarrow$ `Kafka` $\rightarrow$ `Spark Submit` $\rightarrow$ `HDFS Parquet (r=2)` $\rightarrow$ `Spark SQL Analytics` $\rightarrow$ `PostgreSQL Sink (public.batch_kpis)`.

---

## 🌐 Interfaces Web des Services

| Composant | Interface Web | Rôle |
| :--- | :--- | :--- |
| **Spark Master UI** | [http://localhost:8888](http://localhost:8888) | Monitoring du cluster Spark et des 2 Workers |
| **HDFS NameNode UI** | [http://localhost:9870](http://localhost:9870) | Explorateur HDFS et état des 2 DataNodes ($r=2$) |
| **Debezium REST API** | [http://localhost:8083/connectors](http://localhost:8083/connectors) | Statut des connecteurs CDC |
| **MLflow Tracking** | [http://localhost:5000](http://localhost:5000) | Métriques, hyperparamètres et registre de modèles |
| **Streamlit Dashboard**| [http://localhost:8501](http://localhost:8501) | Tableau de bord aéroportuaire en direct *(Semaine 4)* |

---

## 👥 Équipe Projet & Contributions

Projet réalisé dans le cadre des modules **Big Data Plateformes** & **Big Data Analytics** — Cycle Ingénieur (Enseignante : **Pr. El Ghali Btihal**).

* **Abdeljalil IDALAHAJ** :
  * Responsable Architecture Distribuée & Ingestion Streaming
  * Configuration Docker Compose (12 services), PostgreSQL Source WAL & connecteur Debezium CDC
  * Implémentation du cluster Hadoop HDFS (1 NameNode, 2 DataNodes, $r=2$)
  * Ingestion Parquet colonnaire et pipeline Kafka $\rightarrow$ HDFS
* **Ibrahim (Brahim) MEKKAOUI** :
  * Responsable Moteur de Calcul & Big Data Analytics
  * Déploiement du cluster Apache Spark Standalone (1 Master + 2 Workers)
  * Modélisation SQL & requêtes analytiques distribuées Spark SQL (5 KPIs)
  * Persistance des indicateurs dans PostgreSQL Sink (`public.batch_kpis`)
  * Conception du protocole de démonstration intermédiaire
