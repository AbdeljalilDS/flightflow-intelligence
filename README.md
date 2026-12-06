# FlightFlow Intelligence ✈️
### Plateforme Big Data de prédiction en temps réel des retards de vols
**Architecture distribuée : Change Data Capture (CDC), Kafka, HDFS, Spark ML, inférence streaming et tableau de bord**

[![Docker Compose](https://img.shields.io/badge/Docker_Compose-12_Services-blue?logo=docker)](docker-compose.yml)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5.0-orange?logo=apachespark)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.5.0-black?logo=apachekafka)](https://kafka.apache.org/)
[![Debezium CDC](https://img.shields.io/badge/Debezium_CDC-PostgreSQL_WAL-red)](https://debezium.io/)
[![HDFS](https://img.shields.io/badge/Hadoop_HDFS-Replication_2-yellow?logo=apachehadoop)](https://hadoop.apache.org/)
[![MLflow](https://img.shields.io/badge/MLflow-2.10.2-0194E2?logo=mlflow)](https://mlflow.org/)

---

## 📌 Présentation du projet

**FlightFlow Intelligence** prédit, avant le départ, si un vol commercial américain aura un **retard critique (≥ 15 minutes à l'arrivée, seuil FAA/BTS)**, et restitue ces prédictions en temps réel à une tour de contrôle opérationnelle.

* **Ingestion par CDC** : les vols sont insérés dans PostgreSQL ; **Debezium** lit le journal **WAL (`pgoutput`)** et publie chaque insertion dans **Apache Kafka**.
* **Stockage distribué HDFS** : 1 NameNode et 2 DataNodes, facteur de réplication **2**.
* **Calcul Spark Standalone** : 1 Master et 2 Workers (2 cœurs et 512 Mio chacun).
* **Voie froide** : archivage Parquet (Snappy) partitionné par compagnie, puis 5 familles d'indicateurs Spark SQL écrites dans `public.batch_kpis`.
* **Machine Learning & MLOps** : comparaison de 3 techniques Spark ML (régression logistique, Random Forest, GBT), réglage par `CrossValidator`, suivi et registre **MLflow**, modèle versionné dans HDFS.
* **Inférence streaming avec reprise** : Spark Structured Streaming lit Kafka, applique le pipeline sauvegardé et écrit dans PostgreSQL ; le checkpoint HDFS garantit une reprise sans perte ni doublon.
* **Restitution** : tableau de bord **Streamlit** (tour de contrôle, réseau aérien, comparaison voie chaude / voie froide, MLOps, simulateur).

### Données

Extrait réel du fichier **BTS Airline On-Time Performance**, janvier 2022 : **100 000 vols**, 3 compagnies (OO, UA, YX), 260 aéroports, **20,93 %** de vols en retard. Les rapports des Semaines 1 et 2 utilisaient un jeu généré au même schéma (14 compagnies, environ 22 % de retards).

### Résultats principaux (exécution du 4 décembre 2026)

| Élément | Résultat |
| :--- | :--- |
| Découpage chronologique | entraînement jours 1-20 (62 573 vols), validation jours 21-24 (13 634), test jours 25-31 (23 793) |
| Modèle retenu | régression logistique, seuil 0,35 choisi sur la validation, niveau HIGH à partir de 0,699 |
| Test (classe « retard ») | rappel 86,1 %, précision 16,1 %, F1 0,271, ROC-AUC 0,576, PR-AUC 0,188 |
| Versionnement | HDFS `/models/flightflow/LogisticRegression/20261204_212548`, MLflow `FlightFlow-DelayClassifier` v4 (Production) |
| Streaming | 5 000 vols rejoués (jours 25-26) puis 300 vols de mesure : 5 300 prédictions, 0 doublon, 0 perte |
| Latence source → base | médiane 11,7 s, p95 23,7 s (déclenchement toutes les 15 s) |
| Reprise après arrêt | job relancé sur le même checkpoint : aucun vol perdu, aucun doublon |
| Tests | 106 tests pytest (99 du rapport S3-5 + 7 tests de l'EDA Spark) |

Le rapport final (cas métier, données et analyse exploratoire, architecture, ML, streaming, contributions) est [docs/Rapport_Final_FlightFlow.pdf](docs/Rapport_Final_FlightFlow.pdf) ([version Word](docs/Rapport_Final_FlightFlow.docx)) ; les agrégats de l'analyse exploratoire sont dans [docs/eda/eda_stats.json](docs/eda/eda_stats.json) ; les métriques brutes dans [docs/ml_results_v2.json](docs/ml_results_v2.json).

---

## 🏗️ Architecture

```
Simulateur Python ──► PostgreSQL source (5435, WAL logique)
                          │  Debezium Connect (8083, pgoutput)
                          ▼
                    Kafka (9092) — topic flight_cdc.public.flight_departures
                          │
          ┌───────────────┴─────────────────────────────┐
          ▼                                             ▼
VOIE CHAUDE : Spark Structured Streaming      VOIE FROIDE : HDFS (9870 / 9000, r = 2)
  • modèle et seuils chargés depuis HDFS        • Parquet Snappy partitionné par compagnie
  • micro-lots de 15 s, checkpoint HDFS         • Spark SQL : 5 familles de KPI
  • écriture idempotente (anti-jointure)        • Spark ML + MLflow (5000) : entraînement,
          │                                       réglage, registre, modèle versionné
          ▼                                             │
PostgreSQL sink (5433) : flight_predictions ◄──── batch_kpis
          │
          ▼
Streamlit (8501) : tour de contrôle, réseau aérien, comparaison Lambda, MLOps, simulateur
```

Spark Master : UI 8888, port 7077 ; 2 Workers (8081, 8082).

---

## 📂 Structure du dépôt

```
flightflow-intelligence/
├── docker-compose.yml          # 12 services du cluster
├── .env.example                # variables d'environnement (modèle)
├── Makefile                    # commandes Linux / macOS
├── run.ps1                     # mêmes commandes pour Windows PowerShell
├── infra/
│   ├── hadoop/                 # configuration HDFS (réplication 2)
│   ├── debezium/               # connecteur CDC PostgreSQL
│   ├── sql/                    # schémas init_source.sql, init_sink.sql
│   └── healthcheck.py          # audit automatique du cluster (21 contrôles)
├── ingestion/
│   ├── download_flights_data.py      # préparation des données BTS (historique + flux de rejeu)
│   ├── flight_producer_simulator.py  # insertion des vols dans PostgreSQL
│   └── verify_kafka_stream.py        # lecture de contrôle du topic Kafka
├── batch/
│   ├── ingest_to_hdfs.py       # CSV / Kafka → HDFS Parquet
│   ├── verify_hdfs_parquet.py  # audit HDFS (fsck, réplication)
│   ├── spark_sql_analytics.py  # KPI Spark SQL → public.batch_kpis
│   ├── eda_spark.py            # analyse exploratoire Spark SQL (qualité, distributions, facteurs de retard)
│   ├── eda_figures.py          # figures EDA du rapport à partir des agrégats Spark
│   ├── eda_ml_analysis.py      # banc d'essai complémentaire (pandas / scikit-learn, SHAP)
│   ├── train_spark_ml_v2.py    # entraînement final Spark ML + MLflow + HDFS
│   ├── train_spark_ml.py       # ancienne version (5 modèles), conservée pour référence
│   └── demo_week2.py, demo_week3.py, demo_week4.py   # démonstrations enchaînées
├── streaming/
│   ├── predict_streaming.py    # inférence Kafka → PostgreSQL
│   └── verify_fault_tolerance.py  # audit de reprise (checkpoint, offsets, source vs sink)
├── dashboard/                  # application Streamlit (conteneur flightflow-dashboard)
├── tests/                      # 106 tests pytest
├── notebooks/                  # notebook d'exploration
└── docs/                       # rapport final (Word + PDF), rapports hebdomadaires, agrégats et figures EDA, résultats ML
```

---

## ⚡ Exécution pas à pas

Chaque commande existe en deux versions : `make <cible>` (Linux / macOS) et `.\run.ps1 <cible>` (Windows). Les exemples utilisent PowerShell.

### 1. Prérequis
* Docker Desktop avec **au moins 6 Go de RAM** alloués.
* Python 3.9+ en local (ingestion, simulateur, scripts d'audit).

```powershell
pip install -r ingestion/requirements.txt
```

### 2. Démarrer le cluster (12 conteneurs)
```powershell
.\run.ps1 up
docker compose ps        # tous les conteneurs Up / healthy
```

### 3. Préparer les données et le CDC
```powershell
.\run.ps1 data           # historique (100 000 vols) + fichier de rejeu (jours 25-26)
.\run.ps1 register-cdc   # le connecteur doit être "RUNNING"
.\run.ps1 health         # 21/21 contrôles OK
```

### 4. Voie froide : HDFS et Spark SQL
```powershell
.\run.ps1 week2-ingest        # CSV → HDFS Parquet Snappy
.\run.ps1 week2-verify-hdfs   # fsck, réplication 2
.\run.ps1 week2-analytics     # 28 KPI dans public.batch_kpis
.\run.ps1 week3-eda-spark     # analyse exploratoire Spark SQL → docs/eda/eda_stats.json
.\run.ps1 week3-eda-figures   # figures EDA (pip install matplotlib) → docs/figures/eda_spark_*.png
```

### 5. Entraînement et versionnement du modèle
```powershell
.\run.ps1 week3-train         # LR + RF + GBT, tuning CrossValidator, MLflow, HDFS (≈ 25 min)
```
Le meilleur modèle (PR-AUC de validation) est enregistré dans HDFS et passé en **Production** dans MLflow ; ses seuils sont écrits dans `/models/flightflow/thresholds/latest`, que le job streaming lit au démarrage.

### 6. Inférence streaming et tableau de bord
Dans un premier terminal :
```powershell
.\run.ps1 week4-stream        # Spark Structured Streaming (2 cœurs, laisse un worker au batch)
```
Dans un second terminal :
```powershell
.\run.ps1 simulate            # insère les vols dans PostgreSQL → Debezium → Kafka
```
Le tableau de bord tourne dans le conteneur `flightflow-dashboard` : [http://localhost:8501](http://localhost:8501).

### 7. Vérifier la reprise et lancer les tests
```powershell
.\run.ps1 week4-fault-tolerance   # checkpoint, offsets Kafka, aucun vol perdu ni doublon
.\run.ps1 week3-test              # 106 tests, exécutés dans les conteneurs
```
Pour un test de reprise complet : `python streaming/verify_fault_tolerance.py --save-state before.json`, arrêter le job, laisser le simulateur insérer des vols, relancer `week4-stream`, puis `python streaming/verify_fault_tolerance.py --compare before.json --min-day 25`.

---

## 🌐 Interfaces web

| Composant | Adresse | Rôle |
| :--- | :--- | :--- |
| **Spark Master** | [http://localhost:8888](http://localhost:8888) | cluster Spark, 2 workers, applications |
| **HDFS NameNode** | [http://localhost:9870](http://localhost:9870) | explorateur HDFS, 2 DataNodes |
| **Debezium REST** | [http://localhost:8083/connectors](http://localhost:8083/connectors) | statut du connecteur CDC |
| **MLflow** | [http://localhost:5000](http://localhost:5000) | runs, métriques, registre de modèles |
| **Streamlit** | [http://localhost:8501](http://localhost:8501) | tour de contrôle en temps réel |

---

## 👥 Équipe

Projet réalisé dans le cadre des modules **Big Data Plateformes** et **Big Data Analytics**, cycle ingénieur (enseignante : **Pr. El Ghali Btihal**).

* **Abdeljalil IDALAHAJ** : architecture distribuée et ingestion (Docker Compose, PostgreSQL WAL, Debezium CDC, HDFS), préparation des données et pipeline Spark ML, suivi MLflow.
* **Brahim MEKKAOUI** : cluster Spark, analyses Spark SQL et `batch_kpis`, job Structured Streaming, base de restitution et tableau de bord Streamlit, scripts d'exploitation et tests de reprise.
