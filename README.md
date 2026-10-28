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
├── Makefile                        # Commandes simplifiées Linux / macOS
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
├── streaming/                      # [Semaine 3 & 4] Job PySpark Structured Streaming
├── dashboard/                      # [Semaine 4] Application interactive Streamlit
└── docs/                           # Rapports professionnels (LaTeX et Markdown)
```

---

## ⚡ Démarrage Rapide (Pas à Pas)

### 1. Prérequis
* Docker Desktop installé avec **au moins 6 Go de RAM (profil low-memory)** alloués dans les paramètres Docker.
* Python 3.9+ installé localement.

### 2. Démarrer l'infrastructure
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

### 3. Installer les dépendances Python d'ingestion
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

Projet réalisé dans le cadre des modules **Big Data Plateformes** & **Big Data Analytics** —  Cycle Ingénieur (Enseignante : **Pr. El Ghali Btihal**).

* **Étudiant 1** : Lead Data Platform & Streaming (Infrastructure Docker distribuée, HDFS, PostgreSQL Source WAL, Debezium CDC, Kafka, Spark Structured Streaming).
* **Étudiant 2** : Lead Data Science & Analytics (Modélisation de retard FAA, Dataset BTS, Spark SQL, 3 modèles Spark ML, Tuning GBT, MLflow et Dashboard Streamlit).
