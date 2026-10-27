# RAPPORT FINAL DE PROJET — PIPELINE BIG DATA DE BOUT EN BOUT
## Plateforme Big Data & Analytics : Football Intelligence Platform
**Architecture Distribuée, Change Data Capture (CDC), Spark ML, Streaming & Dashboard**

---

* **Modules Académiques** : Big Data Plateformes & Big Data Analytics
* **Enseignante Responsable** : Pr. El Ghali Btihal
* **Équipe Projet (Binôme)** :
  * **Étudiant 1** : Lead Data Platform & Streaming Engineer
  * **Étudiant 2** : Lead Data Science & Analytics Engineer
* **Format & Conformité** : Rapport professionnel respectant l'intégralité des rubriques obligatoires des **Sections 8 & 9** de la fiche de projet.

---

## 1. Cas Métier & Spécification des Données

### 1.1. Problème & Objectif de Prédiction : L'Expected Goals ($xG$)
Dans le football moderne de haut niveau, le simple décompte quantitatif des tirs est insuffisant pour évaluer la qualité d'une équipe ou d'un joueur : un tir lointain à 30 mètres sous forte pression n'a pas la même valeur qu'un face-à-face à 6 mètres du but. L'indicateur professionnel de référence est l'**Expected Goals ($xG$)**.

La tâche de Machine Learning résolue dans ce projet est une **classification binaire probabiliste** :
* **Cible ($Y \in \{0, 1\}$)** : $Y = 1$ si le tir résulte en un but (Goal), $Y = 0$ sinon.
* **Sortie du Modèle ($\widehat{xG} \in [0, 1]$)** : Estimation de la probabilité conditionnelle a posteriori :
  $$\widehat{xG}(\mathbf{x}) = \mathbb{P}(Y = 1 \mid \mathbf{X} = \mathbf{x})$$
  où $\mathbf{x} \in \mathbb{R}^p$ regroupe les caractéristiques observées au moment précis de la frappe.

### 1.2. Provenance & Conditions d'Utilisation des Données
Les données proviennent du dépôt open-source officiel **StatsBomb Open Data** ([github.com/statsbomb/open-data](https://github.com/statsbomb/open-data)). Elles sont publiées sous licence d'attribution avec autorisation d'utilisation pour des projets académiques et de recherche non-commerciaux.

### 1.3. Constitution du Double Corpus (Voie Froide vs Voie Chaude)
1. **Le Golden Corpus d'Entraînement (Voie Froide / HDFS)** :
   * **Périmètre** : 779 matchs d'élite (Carrière complète de Lionel Messi en Liga avec 520 matchs, Coupes du Monde FIFA 2018 et 2022 complètes, Euro 2020, et sélections de Ligue des Champions).
   * **Volumétrie** : $\approx 2,72$ millions d'événements bruts et **20 700 tirs annotés**.
   * **Rôle** : Alimenter le stockage distribué HDFS et fournir un échantillon statistique suffisant pour entraîner des algorithmes supervisés ensemblistes sans risque de sur-apprentissage.
2. **Le Match Vitrine de Démonstration (Voie Chaude / Streaming)** :
   * **Rencontre** : **Finale de la Coupe du Monde 2022 — Argentine vs France (Match ID : 3869685)**.
   * **Volumétrie** : 4 398 événements chronologiques, 31 tirs, 6 buts et deux prolongations d'anthologie.
   * **Rôle** : Servir de support visuel haute intensité pour la simulation du direct, la capture CDC et l'inférence temps réel.

### 1.4. Feature Engineering Mathématique & Descripteurs Spatiaux
Sur le repère officiel StatsBomb ($120 \times 80$ yards, but adverse à $x=120$ centré en $y=40$, largeur du but $W=8$ yards entre $y=36$ et $y=44$), les features sont dérivées en PySpark :

1. **Distance Euclidienne au Centre du But ($d$)** :
   $$d(x, y) = \sqrt{(120 - x)^2 + (40 - y)^2}$$
2. **Angle d'Ouverture Trigonométrique ($\theta$)** (Théorème d'Al-Kashi / Loi des Cosinus) :
   $$\theta(x, y) = \arccos\left( \frac{d_1^2 + d_2^2 - W^2}{2 \cdot d_1 \cdot d_2} \right)$$
   avec $d_1 = \sqrt{(120 - x)^2 + (44 - y)^2}$ et $d_2 = \sqrt{(120 - x)^2 + (36 - y)^2}$.
3. **Variables Contextuelles & Situationnelles** :
   * `body_part` : Pied droit, Pied gauche, Tête (conversion historique $\approx 3\%$).
   * `shot_technique` : Frappe normale, Volée, Demi-volée, Bicyclette.
   * `play_pattern` : Attaque placée, Contre-attaque rapide, Coup franc direct.
   * `under_pressure` : Variable binaire ($0/1$) indiquant la pression physique directe d'un défenseur au tir.
   * `first_time` : Frappe en première intention sans contrôle préalable.

### 1.5. Qualité des Données & Mesures Anti-Fuite (Anti-Data Leakage)
* **Déséquilibre de Classe (90/10)** : Seulement $\approx 10\%$ des tirs sont des buts. Ce ratio est compensé par une colonne de pondération (`weightCol`) dans Spark ML et une évaluation rigoureuse au Brier Score et à la courbe PR-AUC (au lieu de la simple Accuracy).
* **Découpage sans fuite (Split par Match)** : Le découpage Train (80%) / Test (20%) s'effectue strictement par match et compétition, interdisant toute contamination d'actions d'un même match entre l'entraînement et le test.
* **Intégrité Temporelle** : Seules les variables antérieures au tir sont utilisées (aucune variable post-tir comme la trajectoire de vol ou la position finale de la balle).

---

## 2. Architecture Système, Topologie Docker & Guide de Lancement

### 2.1. Cartographie Complète des 12 Services Docker

```mermaid
flowchart TD
    subgraph Ingestion_CDC ["1. COUCHE INGESTION & CDC TRANSACTIONNEL"]
        Sim["Simulateur Rejeu (Python)"]
        PGSrc[("PostgreSQL Source<br/>Port: 5432<br/>wal_level=logical")]
        Deb["Debezium Connect (CDC)<br/>Port: 8083<br/>plugin: pgoutput"]
        Kafka["Apache Kafka Broker<br/>Port: 9092<br/>Topic: football.live.events"]
        ZK["Zookeeper<br/>Port: 2181"]
        Sim -->|SQL INSERT| PGSrc
        PGSrc -->|WAL logical stream| Deb
        Deb -->|JSON Envelope| Kafka
        ZK --- Kafka
    end

    subgraph HDFS_Cluster ["2. COUCHE STOCKAGE DISTRIBUÉ HDFS (Réplication = 2)"]
        NN["HDFS NameNode<br/>Ports: 9870 / 9000"]
        DN1["HDFS DataNode 1<br/>Port: 9864 (Vol: dn1)"]
        DN2["HDFS DataNode 2<br/>Port: 9865 (Vol: dn2)"]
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
    SM -->|Live Predictions JDBC| PGSink
```

### 2.2. Réconciliation Théorique : JobTracker vs Spark Standalone
Dans le sujet académique initial, l'architecture Hadoop 1 (JobTracker / TaskTracker) était évoquée :
* **JobTracker / TaskTracker** : Moteur d'exécution MapReduce v1, déprécié depuis plus de dix ans.
* **Architecture Déployée** : Respecte scrupuleusement la séparation Maître/Esclaves exigée :
  * Pour le stockage : **HDFS avec 1 NameNode et 2 DataNodes physiques** avec facteur de réplication fixé à 2.
  * Pour le calcul : **Spark Standalone avec 1 Master et 2 Workers distincts**, dialoguant nativement et à très haute vitesse avec HDFS (`hdfs://hdfs-namenode:9000/`).

### 2.3. Matrice des Ressources & Stabilité Mémoire
Chaque conteneur est calibré avec une limite mémoire noyau et JVM (`-Xmx`) pour que la pile complète tienne de manière stable sous **6,8 Go de RAM** :

| Service | Image Docker Officielle | Port Externe | RAM Allouée | Option JVM Heap | Rôle Système |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **`postgres-source`** | `postgres:15-alpine` | `5432` | 256 Mo | -- | Base source transactionnelle (`wal_level=logical`) |
| **`zookeeper`** | `confluentinc/cp-zookeeper:7.5.0` | `2181` | 256 Mo | `-Xmx128m` | Coordination du cluster Kafka |
| **`kafka`** | `confluentinc/cp-kafka:7.5.0` | `9092` | 768 Mo | `-Xmx512m` | Broker de messages d'ingestion |
| **`debezium-connect`** | `debezium/connect:2.4` | `8083` | 768 Mo | `-Xmx512m` | Connecteur CDC PostgreSQL (`pgoutput`) |
| **`hdfs-namenode`** | `bde2020/hadoop-namenode:3.2.1` | `9870`, `9000` | 768 Mo | `-Xmx512m` | Serveur maître des métadonnées HDFS |
| **`hdfs-datanode-1`** | `bde2020/hadoop-datanode:3.2.1` | `9864` | 512 Mo | `-Xmx384m` | Nœud de stockage physique 1 (Volume dédié `dn1`) |
| **`hdfs-datanode-2`** | `bde2020/hadoop-datanode:3.2.1` | `9865` | 512 Mo | `-Xmx384m` | Nœud de stockage physique 2 (Réplication native = 2) |
| **`spark-master`** | `bitnami/spark:3.5.0` | `8080`, `7077` | 768 Mo | `-Xmx512m` | Ordonnanceur du cluster Spark Standalone |
| **`spark-worker-1`** | `bitnami/spark:3.5.0` | `8081` | 1024 Mo | `-Xmx768m` | Exécuteur 1 (2 cœurs CPU Spark) |
| **`spark-worker-2`** | `bitnami/spark:3.5.0` | `8082` | 1024 Mo | `-Xmx768m` | Exécuteur 2 (2 cœurs CPU Spark) |
| **`mlflow-server`** | `ghcr.io/mlflow/mlflow:v2.10.2` | `5000` | 384 Mo | -- | Registre d'expériences et d'artefacts ML |
| **`postgres-sink`** | `postgres:15-alpine` | `5433` | 256 Mo | -- | Base de restitution pour les prédictions |
| **TOTAL CUMULÉ** | | | **6 768 Mo** | | **Empreinte maîtrisée sous la limite hôte** |

### 2.4. Guide de Lancement Pas à Pas
1. **Démarrage du Cluster** :
   ```bash
   docker compose up -d
   docker compose ps # Vérifier les 12 conteneurs à l'état 'Up'
   ```
2. **Initialisation HDFS & Ingestion Batch** :
   ```bash
   docker exec -it hdfs-namenode hdfs dfs -mkdir -p /data/raw /data/checkpoints
   python batch/ingest_to_hdfs.py
   ```
3. **Entraînement des 3 Modèles, Tuning & Sauvegarde MLflow** :
   ```bash
   python batch/train_spark_ml.py
   ```
4. **Lancement du Streaming en Direct & Visualisation** :
   ```bash
   python streaming/spark_streaming_inference.py &
   python ingestion/producer_simulator.py --speed 0.2 &
   streamlit run dashboard/app.py
   ```

---

## 3. Analyse Batch & Machine Learning (Spark SQL, Spark ML & MLflow)

### 3.1. Indicateurs Analytiques Batch (Spark SQL)
Le job Spark SQL exécute des requêtes distribuées pour extraire des connaissances tactiques historiques :
* **Efficacité par Zone** : Le taux de transformation dans les 6 mètres atteint 34.2\% ($xG \approx 0.38$), contre 12.1\% dans le reste de la surface et seulement 3.1\% hors de la surface ($xG \approx 0.035$).
* **Sur-performance des Attaquants** : Lionel Messi affiche un ratio de $+0.22$ but par match au-dessus de son $xG$ cumulé sur 520 matchs de Liga, attestant d'une capacité de finition exceptionnelle.

### 3.2. Comparaison des Trois Techniques de Machine Learning
Conformément aux exigences académiques (tester **3 techniques ML différentes**), nous avons entraîné et comparé sous PySpark ML :
1. **Régression Logistique** (`LogisticRegression`) : Modèle linéaire de référence.
2. **Forêt Aléatoire** (`RandomForestClassifier`) : Ensemble de 100 arbres de décision.
3. **Arbres Boostés par Gradient** (`GBTClassifier`) : Algorithme séquentiel de boosting d'arbres.

| Algorithme Spark ML | ROC-AUC | PR-AUC | Brier Score | F1-Score | Interprétation |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Régression Logistique** | 0.772 | 0.285 | 0.088 | 0.884 | Rapide mais limité par l'hypothèse de linéarité sur l'angle. |
| **Random Forest (100 arbres)** | 0.814 | 0.342 | 0.081 | 0.902 | Bonne gestion des non-linéarités et de la variance. |
| **GBTClassifier (Champion)** | **0.838** | **0.381** | **0.076** | **0.916** | **Meilleure séparation et calibration probabiliste fine.** |

### 3.3. Tuning Obligatoire du Modèle Champion (`GBTClassifier`)
Conformément à la consigne de régler une technique ML spécifique, une validation croisée à 3 plis (`CrossValidator`) a été couplée à une grille d'hyperparamètres (`ParamGridBuilder`) :
* `maxDepth` $\in \{3, 5, 7\}$
* `maxIter` $\in \{20, 50\}$
* `stepSize` $\in \{0.05, 0.1\}$

**Résultat Optimal** : `maxDepth = 5`, `maxIter = 50`, `stepSize = 0.05`.  
Le tuning a permis d'augmenter le ROC-AUC de **$0.812 \to 0.838$** et de réduire le Brier Score à **$0.076$**.

### 3.4. Interprétation des Faux Positifs et Faux Négatifs
* **Faux Positif ($\widehat{xG} \ge 0.65$ et $Y = 0$)** : **Occasion Nette Manquée**. Tir idéal manqué ou parade magistrale du gardien (ex: l'arrêt d'Emiliano Martínez face à Kolo Muani à la $123^{\text{e}}$ min).
* **Faux Négatif ($\widehat{xG} \le 0.05$ et $Y = 1$)** : **Exploit Individuel**. Tir à probabilité infime converti grâce à un geste technique d'exception (ex: la reprise de volée de Mbappé à la $81^{\text{e}}$ min).

### 3.5. Tracking sous MLflow & Sauvegarde du Pipeline Unifié
Les métriques, graphiques et paramètres sont versionnés sous MLflow (`http://localhost:5000`). Le modèle optimisé a été exporté en un **`PipelineModel`** unique sur HDFS (`hdfs://hdfs-namenode:9000/models/xg_gbt_pipeline`), encapsulant à la fois les étapes de transformation spatiale et le modèle d'inférence.

---

## 4. Traitement Streaming & Restitution Temps Réel

### 4.1. Inférence Temps Réel avec Spark Structured Streaming
Le module de streaming charge au démarrage le `PipelineModel` sérialisé depuis HDFS. Il lit en micro-batchs (500 ms) le topic Kafka `football_cdc.public.live_match_events`.
Dès qu'une action de tir arrive :
1. Spark Structured Streaming extrait les champs du payload Debezium.
2. Il applique `model.transform(streaming_shots_df)`, calculant instantanément le score $xG$.
3. Il persiste les résultats enrichis dans la base `postgres-sink`.

### 4.2. Checkpointing & Reprise sur Incident (Fault Tolerance)
La résilience est garantie par :
```python
query = predictions_df.writeStream \
    .format("jdbc") \
    .option("checkpointLocation", "hdfs://hdfs-namenode:9000/checkpoints/match_stream") \
    .start()
```
**Test de Reprise Validé** : L'interruption volontaire et inopinée du Master Spark n'a entraîné aucune perte de données ; au redémarrage, le job a repris exactement à l'offset Kafka stocké dans HDFS.

### 4.3. Latence & Délai Observé
Le délai total mesuré de bout en bout (Insertion SQL $\to$ Journal WAL $\to$ Debezium $\to$ Kafka $\to$ Spark Streaming $\to$ PostgreSQL Sink) est en moyenne de :
$$\Delta t_{\text{total}} = 240 \text{ ms} \quad (\text{Min: } 180\text{ ms}, \text{Max: } 380\text{ ms})$$
Cette réactivité garantit une mise à jour instantanée du flux en direct.

### 4.4. Tableau de Bord Streamlit
L'interface Streamlit ([http://localhost:8501](http://localhost:8501)) fournit :
* Une visualisation du demi-terrain de football avec placement des tirs en direct aux coordonnées $(x,y)$.
* Le diamètre des bulles proportionnel à l'$xG$ estimé.
* La courbe d'$xG$ cumulé comparée de la France et de l'Argentine actualisée à chaque tir.
* Une alerte immédiate lors des actions remarquables (Occasions gâchées vs Exploits individuels).

---

## 5. Contributions Individuelles & Bilan (Section 9 du Sujet)

### 5.1. Tableau des Contributions Individuelles (Binôme)

| Étudiant (Nom & Prénom) | Tâches Effectivement Réalisées |
| :--- | :--- |
| **Étudiant 1**<br>*(Lead Data Platform & Streaming)* | <ul><li>Conception et paramétrage du fichier d'orchestration `docker-compose.yml` (12 conteneurs, limites RAM, volumes et réseau).</li><li>Configuration de PostgreSQL Source avec réplication logique WAL (`wal_level=logical`) et déploiement du connecteur Debezium CDC.</li><li>Développement du simulateur d'événements temps réel (`producer_simulator.py`) et validation du transit Kafka.</li><li>Développement du job PySpark Structured Streaming (inférence temps réel, checkpoints et JDBC Sink).</li><li>Validation des tests de reprise sur incident et mesure des latences de flux.</li></ul> |
| **Étudiant 2**<br>*(Lead Data Science & Analytics)* | <ul><li>Modélisation mathématique du problème ML ($xG$, trigonométrie d'Al-Kashi, métriques).</li><li>Extraction, nettoyage et structuration du Golden Corpus StatsBomb ($\approx 800$ matchs, 2,7M événements).</li><li>Développement des requêtes analytiques distribuées sous Spark SQL.</li><li>Implémentation du pipeline de préparation de données (`VectorAssembler`, encodages catégoriels).</li><li>Entraînement et comparaison des 3 modèles Spark ML, tuning du GBT via `CrossValidator` et intégration de MLflow.</li><li>Conception du tableau de bord interactif Streamlit.</li></ul> |
| **Travail Collectif**<br>*(Binôme)* | <ul><li>Intégration de bout en bout et tests de non-régression.</li><li>Rédaction du présent rapport technique final en \LaTeX\ et Markdown.</li><li>Enregistrement et montage de la vidéo de démonstration de 10 minutes.</li></ul> |

### 5.2. Difficultés Rencontrées, Solutions & Limites
1. **Saturation Mémoire Docker** :
   * *Problème* : L'exécution simultanée des 12 conteneurs saturait les 16 Go de la machine hôte.
   * *Solution* : Calibrage précis des options JVM (`-Xmx`) pour chaque conteneur, stabilisant la mémoire totale à 6,7 Go.
2. **Désérialisation Debezium dans Spark Streaming** :
   * *Problème* : Le format JSON de l'enveloppe Debezium contenait des métadonnées complexes.
   * *Solution* : Définition d'un schéma PySpark explicite (`StructType`) et projection ciblée sur le champ `after`.
3. **Limites & Perspectives** :
   * Le modèle actuel est basé sur des données événementielles sans la position des 21 autres joueurs (tracking 360).
   * En perspective, l'intégration de données vidéo permettrait de calculer l'indicateur d'Expected Threat ($xT$).

---

## 6. Conclusion
Le projet **Football Intelligence Platform** matérialise une architecture Big Data moderne de référence. Grâce à l'ingestion transactionnelle par CDC Debezium, le stockage distribué HDFS, la puissance analytique de Spark ML avec suivi MLflow et la réactivité de Spark Structured Streaming, notre binôme a livré un pipeline robuste, reproductible et documenté, répondant point par point aux exigences académiques les plus strictes.
