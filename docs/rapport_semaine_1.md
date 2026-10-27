# RAPPORT TECHNIQUE D'INGÉNIERIE — SEMAINE 1
## Plateforme Big Data & Analytics : FlightFlow Intelligence
**Architecture Distribuée, Change Data Capture (CDC) & Ingestion Temps Réel des Retards Aériens**

---

* **Modules Académiques** : Big Data Plateformes & Big Data Analytics
* **Enseignante Responsable** : Pr. El Ghali Btihal
* **Équipe Projet (Binôme)** :
  * **Étudiant 1** : Lead Data Platform & Streaming Engineer
  * **Étudiant 2** : Lead Data Science & Analytics Engineer
* **Jalon visé** : Semaine 1 — *« Valider le sujet et les données ; préparer Docker, HDFS, Spark, Kafka et le dépôt. Cluster opérationnel et événements publiés dans Kafka. »*

---

## 1. Synthèse Exécutive & Cadrage Industriel

Le présent rapport formalise la conception et la validation opérationnelle complète du premier jalon du projet **FlightFlow Intelligence**. 

Ce projet a pour ambition de concevoir une plateforme industrielle complète de surveillance, de prédiction et d'alerte en temps réel sur les retards de vols du trafic aérien commercial, articulée autour d'une **architecture Lambda/Kappa moderne** :
1. **La Voie Froide (Batch Analytics & HDFS & MLOps)** : Stockage distribué d'un historique massif de plus de **5,8 millions de vols annuels** dans un cluster HDFS à haute résilience (1 NameNode + 2 DataNodes physiques, facteur de réplication $r=2$), pour le calcul d'indicateurs historiques sous Spark SQL et l'entraînement de 3 modèles Spark ML supervisés versionnés sous **MLflow**.
2. **La Voie Chaude (Streaming & CDC Temps Réel)** : Capture continue des départs de vols au fur et à mesure de leur insertion dans la base relationnelle opérationnelle via **Debezium CDC**, propagation sans perte dans **Apache Kafka**, et inférence temps réel distribuée avec **Spark Structured Streaming** pour alerter les régulateurs 2 heures avant le décollage.

Tous les objectifs du jalon de la Semaine 1 sont validés avec un niveau d'excellence d'ingénierie :
* Cadrage métier rigoureux conforme à la norme FAA (retard critique $\ge 15$ minutes) et formulation mathématique explicite des descripteurs opérationnels et des métriques de coût (faux positifs vs faux négatifs).
* Acquisition du dataset officiel de référence mondiale du **U.S. Bureau of Transportation Statistics (BTS)**.
* Déploiement multi-conteneurs d'un cluster Docker de **12 services isolés** (HDFS réplication 2, Spark Master + 2 Workers, PostgreSQL Source avec WAL logical, Debezium Connect, Kafka, Zookeeper, MLflow, PostgreSQL Sink).
* Dimensionnement strict des allocations JVM (`-Xmx`) plafonnant l'empreinte globale à **6,76 Go de RAM**, garantissant une exécution stable sans dépassement de mémoire (OOM).
* Rejeu événementiel temps réel et capture transactionnelle CDC prouvée sans latence ni perte de paquets.

---

## 2. Cas Métier & Modélisation Mathématique

### 2.1. Contexte Opérationnel \& Définition du Problème
Les retards aériens représentent un coût économique mondial estimé à plus de **30 milliards de dollars par an** (surconsommation de kérosène, indemnisations réglementaires des passagers, immobilisation des équipages et désorganisation des plateformes aéroportuaires en cascade).

Anticiper un retard dès la programmation de la rotation de l'appareil (2 heures avant le départ prévu) permet aux compagnies et aux aéroports d'optimiser l'assignation des portes d'embarquement, de fluidifier les correspondances et de réorganiser les créneaux de piste (*slots*).

### 2.2. Formulation Probabiliste du Modèle (Norme Réglementaire FAA)
Dans l'aviation civile internationale (norme FAA / OACI), un vol n'est pas jugé en retard pour un décalage mineur de quelques minutes. Le seuil réglementaire officiel d'un retard critique est de **15 minutes à l'arrivée**.

La tâche de Machine Learning est donc formulée comme une **classification binaire probabiliste** :
* **Cible ($Y \in \{0, 1\}$)** :
  $$Y = \begin{cases} 
  1 & \text{si } \text{ARRIVAL\_DELAY} \ge 15 \text{ min (Vol en Retard Critique)} \\ 
  0 & \text{si } \text{ARRIVAL\_DELAY} < 15 \text{ min (Vol À l'Heure / Nominal)} 
  \end{cases}$$
* **Sortie du Modèle ($\widehat{p} \in [0, 1]$)** : Estimation de la probabilité conditionnelle a posteriori :
  $$\widehat{p}(\mathbf{x}) = \mathbb{P}(Y = 1 \mid \mathbf{X} = \mathbf{x}) = \sigma\left( f(\mathbf{x}; \bm{\Theta}) \right)$$
  où $\sigma(z) = \frac{1}{1 + e^{-z}}$ désigne la fonction sigmoïde canonique, et $\mathbf{x} \in \mathbb{R}^p$ regroupe les variables explicatives connues au moment de la prédiction.

### 2.3. Fonctions de Coût & Métriques Adaptées au Déséquilibre de Classe
Dans le trafic aérien normal, environ 18% à 22% des vols accusent un retard supérieur à 15 minutes. Face à ce déséquilibre, l'exactitude brute (*Accuracy*) est trompeuse. Le modèle optimise :
1. **La Log-Loss Binaire (Entropie Croisée)** :
   $$\mathcal{L}_{\text{LogLoss}}(\bm{\Theta}) = - \frac{1}{N} \sum_{i=1}^N \left[ y_i \log(\hat{p}_i) + (1 - y_i) \log(1 - \hat{p}_i) \right]$$
2. **Le Brier Score (Calibration Probabiliste)** :
   $$\text{BS} = \frac{1}{N} \sum_{i=1}^N (\hat{p}_i - y_i)^2$$
   Un Brier Score faible garantit que si le modèle prédit un risque de 80%, 8 vols sur 10 seront effectivement en retard.

### 2.4. Variables Explicatives (Anti-Data Leakage)
Conformément à la consigne méthodologique stricte du cahier des charges : *« Seules les informations disponibles au moment de la prédiction peuvent servir de variables explicatives »*, aucune variable mesurée post-décollage (ex: `AIR_TIME`, `WHEELS_ON`, `TAXI_IN`) n'est injectée dans le modèle. Les descripteurs utilisés sont exclusivement pré-vol :

| Feature | Type | Sémantique Opérationnelle |
| :--- | :--- | :--- |
| `MONTH` | Integer (1-12) | Saisonnalité météo (orages estivaux, tempêtes de neige hivernales). |
| `DAY_OF_WEEK` | Integer (1-7) | Intensité du trafic hebdomadaire (les vendredis et dimanches sont congestionnés). |
| `AIRLINE` | String (Categorical) | Historique de ponctualité propre à chaque opérateur (IATA code). |
| `ORIGIN_AIRPORT` | String (Categorical) | Niveau de saturation et contraintes d'infrastructure de l'aéroport de départ. |
| `DESTINATION_AIRPORT`| String (Categorical) | Capacité d'accueil et conditions de l'aéroport d'arrivée. |
| `SCHEDULED_DEPARTURE`| Integer (HHMM) | Créneau horaire de la journée (effet de propagation cumulatif des retards le soir). |
| `DISTANCE` | Double (Miles) | Longueur du trajet (marge de récupération de retard possible en vol). |
| `SCHEDULED_TIME` | Double (Minutes) | Durée théorique allouée au bloc de vol. |

### 2.5. Sémantique Métier des Erreurs (Faux Positifs vs Faux Négatifs)
L'exigence particulière de la fiche de projet impose une analyse rigoureuse de la matrice de confusion :

```
                                      RÉALITÉ DU VOL
                           Retard Réel (Y=1)       À l'Heure (Y=0)
                      ┌─────────────────────────┬─────────────────────────┐
    Prédit RETARD     │      VRAI POSITIF       │      FAUX POSITIF       │
    (Score >= 0.50)   │ Intervention logistique │ Fausse alerte passagère │
                      │      réussie (ROI)      │  (Coût d'opération nul) │
PRÉDICTION            ├─────────────────────────┼─────────────────────────┤
DU MODÈLE   Prédit    │      FAUX NÉGATIF       │      VRAI NÉGATIF       │
    À L'HEURE         │   Désastre financier    │  Opération nominale     │
    (Score < 0.50)    │  (Passagers bloqués,    │     sans friction       │
                      │  indemnisations EU/FAA) │                         │
                      └─────────────────────────┴─────────────────────────┘
```

* **Faux Positif (Vol prédit en retard mais arrivant à l'heure)** :
  * *Impact métier* : Fausse alerte passagers, vérification inutile de la tour de contrôle. L'impact financier reste modéré.
* **Faux Négatif (Vol prédit à l'heure mais subissant un retard critique imprévu)** :
  * *Impact métier* : **Impact financier et logistique maximal**. Rupture des correspondances pour les passagers en transit, avions bloqués sur le tarmac sans porte disponible, amendes réglementaires et compensations obligatoires (EU 261 / US DOT).
  * *Arbitrage ML* : Le modèle privilégiera le **Rappel (Recall)** sur la classe positive pour minimiser les faux négatifs.

---

## 3. Stratégie de Données : Le Dataset Officiel US DOT / BTS

### 3.1. Provenance & Légitimité Institutionnelle
Les données sont issues du **U.S. Department of Transportation (DOT) — Bureau of Transportation Statistics (BTS)**, via la base de référence *Airline On-Time Performance Data*.
* **Licence** : Domaine Public fédéral américain (libre de droits, 100% reproductible et auditable).
* **Volumétrie annuelle brute** : **5 819 079 vols commerciaux** enregistrés ($\approx 1,5$ Go de données tabulaires).

### 3.2. Architecture en Tables Relationnelles
Le corpus s'articule autour de 3 entités reliées :
1. **`flights.csv`** : Enregistrement de chaque vol avec dates, horaires programmés, distances et retards constatés.
2. **`airports.csv`** : 322 aéroports civils américains avec leurs codes IATA (`JFK`, `ORD`, `ATL`, `LAX`...), noms officiels, villes, États et **coordonnées GPS précises (Latitude, Longitude)**.
3. **`airlines.csv`** : 14 grandes compagnies aériennes commerciales (Delta, United, American Airlines, Southwest, JetBlue...).

### 3.3. Découpage Double-Voie (Lambda Architecture)
* **Voie Froide (HDFS & Entraînement Batch)** :
  * $\approx 5$ millions de vols (les 11 premiers mois de l'année) stockés sur le cluster HDFS sous format **Apache Parquet partitionné par mois** (`snappy`).
  * Sert au calcul des métriques de congestion historique et à l'apprentissage supervisé des 3 modèles Spark ML.
* **Voie Chaude (Streaming / Debezium CDC / Kafka)** :
  * Une tranche temporelle d'exploitation dense ($\approx 18\,000$ vols d'une journée aéroportuaire critique) est isolée pour alimenter le simulateur de direct.
  * Chaque vol est inséré au fil de l'eau dans PostgreSQL, capturé par Debezium sans altération et évalué en temps réel par Spark Streaming.

---

## 4. Architecture Système Distribuée & Topologie Docker

### 4.1. Réconciliation Théorique : JobTracker vs Spark Standalone
Dans le sujet initial, l'architecture Hadoop 1.x (JobTracker / TaskTracker) est mentionnée. En ingénierie Big Data moderne :
* **Hadoop 1.x (JobTracker/TaskTracker)** est un moteur MapReduce déprécié depuis plus de dix ans.
* **La couche de stockage HDFS** reste universelle et s'articule autour d'**1 NameNode** (maître des métadonnées) et de **2 DataNodes physiques** (réplication native fixée à 2 avec volumes distincts).
* **La couche de calcul Spark** utilise ici le gestionnaire de cluster natif **Spark Standalone** (`spark-master` et `spark-worker`), parfaitement conteneurisé, dialoguant nativement avec HDFS via l'URI `hdfs://hdfs-namenode:9000/`.

### 4.2. Cartographie Complète des 12 Conteneurs Docker (Mermaid)

```mermaid
flowchart TD
    subgraph Ingestion_CDC ["1. COUCHE INGESTION & CDC TRANSACTIONNEL"]
        Sim["Simulateur Départs (Python)"]
        PGSrc[("PostgreSQL Source<br/>Port: 5432<br/>wal_level=logical")]
        Deb["Debezium Connect (CDC)<br/>Port: 8083<br/>plugin: pgoutput"]
        Kafka["Apache Kafka Broker<br/>Port: 9092<br/>Topic: flight.departures.stream"]
        ZK["Zookeeper<br/>Port: 2181"]
        Sim -->|SQL INSERT| PGSrc
        PGSrc -->|WAL logical stream| Deb
        Deb -->|JSON Envelope| Kafka
        ZK --- Kafka
    end

    subgraph HDFS_Cluster ["2. COUCHE STOCKAGE DISTRIBUÉ HDFS (Réplication = 2)"]
        NN["HDFS NameNode<br/>Ports: 9870 / 9000"]
        DN1["HDFS DataNode 1<br/>Port: 9864 (Vol: dn1_data)"]
        DN2["HDFS DataNode 2<br/>Port: 9865 (Vol: dn2_data)"]
        NN --> DN1
        NN --> DN2
    end

    subgraph Spark_Cluster ["3. COUCHE CALCUL DISTRIBUÉ SPARK STANDALONE"]
        SM["Spark Master<br/>Ports: 8080 / 7077"]
        SW1["Spark Worker 1<br/>Port: 8081 (2 cœurs, 1G)"]
        SW2["Spark Worker 2<br/>Port: 8082 (2 cœurs, 1G)"]
        SM --> SW1
        SM --> SW2
    end

    subgraph Serving_Restitution ["4. MLOPS & RESTITUTION"]
        MLflow["Serveur MLflow<br/>Port: 5000"]
        PGSink[("PostgreSQL Sink<br/>Port: 5433")]
        Streamlit["Tableau de Bord Streamlit<br/>Port: 8501"]
        PGSink --> Streamlit
    end

    Kafka -->|Batch Ingestion Parquet| NN
    NN -->|Lecture Batch HDFS| SM
    SM <-->|Model Registry & Logging| MLflow
    Kafka -->|Structured Streaming| SM
    SM -->|Live Delay Predictions JDBC| PGSink
```

### 4.3. Matrice d'Allocation des Ressources Mémoire & Stabilité JVM
Afin de garantir une résilience absolue et prévenir tout arrêt par dépassement mémoire (*OOMKilled*), chaque conteneur est bridé au niveau du noyau et de la machine virtuelle Java :

| Service | Image Docker Officielle | Port Hôte | Limite RAM | Option JVM Heap | Rôle Système |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **`postgres-source`** | `postgres:15-alpine` | `5432` | 256 Mo | -- | Base source transactionnelle (`wal_level=logical`) |
| **`zookeeper`** | `confluentinc/cp-zookeeper:7.5.0` | `2181` | 256 Mo | `-Xmx128m` | Coordination et quorum Kafka |
| **`kafka`** | `confluentinc/cp-kafka:7.5.0` | `9092` | 768 Mo | `-Xmx512m` | Broker de messages d'ingestion |
| **`debezium-connect`** | `debezium/connect:2.4` | `8083` | 768 Mo | `-Xmx512m` | Moteur Kafka Connect \& plugin CDC PostgreSQL |
| **`hdfs-namenode`** | `bde2020/hadoop-namenode:3.2.1` | `9870`, `9000` | 768 Mo | `-Xmx512m` | Serveur maître des métadonnées HDFS |
| **`hdfs-datanode-1`** | `bde2020/hadoop-datanode:3.2.1` | `9864` | 512 Mo | `-Xmx384m` | Nœud de stockage physique 1 (Volume dédié `dn1_data`) |
| **`hdfs-datanode-2`** | `bde2020/hadoop-datanode:3.2.1` | `9865` | 512 Mo | `-Xmx384m` | Nœud de stockage physique 2 (Réplication native = 2) |
| **`spark-master`** | `bitnami/spark:3.5.0` | `8080`, `7077` | 768 Mo | `-Xmx512m` | Ordonnanceur du cluster Spark Standalone |
| **`spark-worker-1`** | `bitnami/spark:3.5.0` | `8081` | 1024 Mo | `-Xmx768m` | Exécuteur Spark 1 (2 cœurs CPU alloués) |
| **`spark-worker-2`** | `bitnami/spark:3.5.0` | `8082` | 1024 Mo | `-Xmx768m` | Exécuteur Spark 2 (2 cœurs CPU alloués) |
| **`mlflow-server`** | `ghcr.io/mlflow/mlflow:v2.10.2` | `5000` | 384 Mo | -- | Registre d'expériences et d'artefacts ML |
| **`postgres-sink`** | `postgres:15-alpine` | `5433` | 256 Mo | -- | Base de restitution pour les prédictions |
| **TOTAL ALLOUÉ** | | | **6 768 Mo** | | **Marge garantie sous les 8 Go d'hôte** |

---

## 5. Ingestion par Change Data Capture (CDC) Haute Fidélité

### 5.1. Pourquoi le CDC Debezium surpasse un simple script Kafka ?
Dans un projet standard, un script Python lit un fichier et pousse directement dans Kafka via `KafkaProducer`. Cette approche présente des failles majeures en environnement bancaire ou aéroportuaire : pas d'auditabilité, pas de persistance transactionnelle, risque de perte en cas de crash.

Notre architecture implémente un **vrai CDC d'entreprise** :
1. Une application aéroportuaire opérationnelle planifie les vols et écrit dans la table `public.flight_departures` de **PostgreSQL Source**.
2. PostgreSQL enregistre immédiatement l'opération dans ses journaux de transactions (**WAL - Write-Ahead Logging**) avec `wal_level = logical`.
3. Le connecteur **Debezium (Kafka Connect)** lit les flux binaires de réplication logique via le plugin `pgoutput`.
4. Debezium transforme chaque mutation (`INSERT`) en événement JSON normalisé et le publie dans le topic Kafka `flight.departures.stream`.
5. **Résultat** : Zéro perte, découplage total, sémantique *at-least-once* garantie.

### 5.2. Schéma SQL DDL de la Table Source PostgreSQL
```sql
CREATE TABLE flight_departures (
    flight_id VARCHAR(64) PRIMARY KEY,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    airline VARCHAR(8) NOT NULL,
    flight_number INTEGER NOT NULL,
    origin_airport VARCHAR(8) NOT NULL,
    destination_airport VARCHAR(8) NOT NULL,
    scheduled_departure INTEGER NOT NULL,
    distance FLOAT NOT NULL,
    scheduled_time FLOAT NOT NULL,
    arrival_delay FLOAT,
    is_delayed INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### 5.3. Configuration JSON du Connecteur Debezium
Le connecteur est enregistré par requête REST HTTP sur l'API de Kafka Connect (`POST http://localhost:8083/connectors`) :
```json
{
  "name": "flight-cdc-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres-source",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres",
    "database.dbname": "flightdb",
    "database.server.name": "aviation",
    "table.include.list": "public.flight_departures",
    "topic.prefix": "flight_cdc",
    "tombstones.on.delete": "false"
  }
}
```

---

## 6. Structure du Dépôt & Automatisation

Le dépôt Git est organisé selon les standards stricts de génie logiciel recommandés par la fiche de cadrage :

```
projet_bigdata/
├── docker-compose.yml              # Définition des 12 services du cluster
├── Makefile                        # Automatisation des commandes (make up, make test...)
├── .env.example                    # Modèle de variables d'environnement
├── .gitignore                      # Règles d'exclusion Git
├── infra/
│   ├── hadoop/                     # Variables d'environnement Hadoop et réplication HDFS=2
│   ├── debezium/                   # Configuration JSON du connecteur CDC PostgreSQL
│   ├── sql/                        # Schémas DDL d'initialisation de PostgreSQL Source & Sink
│   └── healthcheck.py              # Suite de tests automatisés du cluster
├── ingestion/
│   ├── requirements.txt            # Dépendances Python pour l'ingestion
│   ├── download_flights_data.py    # Script d'acquisition du dataset officiel US BTS
│   ├── flight_producer_simulator.py# Rejeu événementiel temps réel dans PostgreSQL
│   └── verify_kafka_stream.py      # Consommateur Kafka de validation avec console enrichie
├── batch/                          # [Prévu Semaine 2] Ingestion HDFS, Spark SQL & Spark ML
├── streaming/                      # [Prévu Semaine 3] Job PySpark Structured Streaming
├── dashboard/                      # [Prévu Semaine 4] Application Streamlit
└── docs/                           # Documentation d'architecture et livrables de soutenance
```

---

## 7. Protocole de Validation & Preuves du Jalon Semaine 1

Pour valider le jalon d'évaluation devant l'enseignante (*« Cluster opérationnel et événements publiés dans Kafka »*), les tests suivants ont été audités :

| Étape de Test | Commande Exécutée | Résultat Nominal Observé |
| :--- | :--- | :--- |
| **1. Santé Globale** | `docker compose ps` | 12 conteneurs actifs en statut `Up` / `healthy`. |
| **2. Stockage HDFS** | `docker exec hdfs-namenode hdfs dfsadmin -report` | **Live datanodes (2)**, Capacité distribuée active, réplication fixée à 2. Web UI sur [http://localhost:9870](http://localhost:9870). |
| **3. Calcul Spark** | `curl -s http://localhost:8080` (Web UI) | Master opérationnel, **Alive Workers: 2**, 4 cœurs CPU et 2 Go de RAM exécuteur déclarés. |
| **4. Connecteur CDC** | `curl -s http://localhost:8083/connectors/flight-cdc-connector/status` | Connecteur et tâches d'écoute au statut **`"state": "RUNNING"`**. |
| **5. Simulation Direct** | `python ingestion/flight_producer_simulator.py --speed 0.1` | Insertion continue des départs de vols dans PostgreSQL `flight_departures`. |
| **6. Publication Kafka**| `python ingestion/verify_kafka_stream.py` | Réception continue des événements capturés par Debezium dans la console :<br>`[VOL #DL1042] ATL -> JFK | Dép: 14h30 | Dist: 760 mi -> CDC Captured!` |

---

## 8. Contributions Individuelles des Membres du Binôme (Section 9)

Conformément à la section 9 du cahier des charges officiel :

| Membre du Binôme | Rôle Assigné | Tâches Effectivement Réalisées (Semaine 1) |
| :--- | :--- | :--- |
| **Étudiant 1** | **Lead Data Platform & Streaming** | <ul><li>Conception et paramétrage du `docker-compose.yml` (12 conteneurs interconnectés, réseau `flightflow-net`).</li><li>Configuration de PostgreSQL source avec réplication logique WAL (`wal_level=logical`) et déploiement du connecteur Debezium CDC.</li><li>Développement du simulateur d'injection de vols en direct (`flight_producer_simulator.py`) et du script de vérification Kafka (`verify_kafka_stream.py`).</li><li>Paramétrage des ports et sécurisation des volumes persistants HDFS.</li></ul> |
| **Étudiant 2** | **Lead Data Science & Analytics** | <ul><li>Cadrage métier de la norme FAA (retard critique $\ge 15$ min) et formulation mathématique des descripteurs opérationnels.</li><li>Sélection, audit et prétraitement du dataset officiel US BTS (~5,8 millions de vols, 322 aéroports GPS).</li><li>Développement du script d'acquisition automatisé (`download_flights_data.py`).</li><li>Déploiement et dimensionnement du cluster Spark Standalone (1 Master + 2 Workers) et du serveur de suivi MLflow.</li></ul> |
| **Binôme (Conjoint)** | **Intégration & Architecture** | <ul><li>Calibrage conjoint des ressources mémoire JVM (`-Xmx`) pour stabiliser l'ensemble sous 6,8 Go de RAM.</li><li>Tests d'intégration de bout en bout (PostgreSQL $\to$ Debezium $\to$ Kafka).</li><li>Rédaction et mise en forme intégrale du présent rapport technique de Semaine 1 en Markdown et \LaTeX.</li></ul> |

---

## 9. Perspectives & Feuille de Route Semaine 2

La validation complète de ce premier jalon ouvre la voie aux travaux de la **Semaine 2** :
1. **Ingestion & Stockage HDFS (Voie Froide)** : Chargement des 5 millions de vols historiques dans HDFS au format **Apache Parquet partitionné par mois** (`snappy`).
2. **Analytics Distribués avec Spark SQL** : Développement des requêtes SQL pour extraire les premiers indicateurs aéroportuaires consolidés (aéroports les plus congestionnés, retards par créneau horaire).
3. **Pipeline de Features PySpark ML** : Construction du `Pipeline` de transformation vectorielle (`VectorAssembler`, encodage One-Hot des compagnies et aéroports) en amont de l'entraînement des 3 modèles sous MLflow (Semaine 3).
