# Architecture de Données - Pipeline Analytique d'Actualités

Ce projet implémente une architecture de données complète (Data Engineering Pipeline) pour la collecte, le traitement, le stockage et la visualisation d'articles de presse provenant de multiples sources (Hespress, CNN, BBC, Reuters, AlJazeera, etc.). Il s'appuie sur une approche **Medallion Architecture** (Bronze, Silver, Gold).

## 🚀 Comment démarrer ce projet

### Prérequis
- Docker et Docker Compose installés sur votre machine.
- Au moins 8 Go de RAM alloués à Docker (recommandé pour exécuter tous les services : Spark, Kafka, Airflow, etc.).

### Lancement

1. **Cloner le projet** et se placer dans le répertoire racine (là où se trouve le `docker-compose.yml`).
2. **Démarrer les services** avec Docker Compose :
   ```bash
   docker-compose up -d
   ```
   *(Lors du premier lancement, cela peut prendre un certain temps pour télécharger les images et initialiser les conteneurs).*

3. **Accéder aux différentes interfaces :**
   - **Apache Airflow** (Orchestration des pipelines) : [http://localhost:8081](http://localhost:8081)
     - *Identifiants par défaut : admin / admin123 (ou configurés via `init_airflow.sh`)*
   - **Apache Superset** (Tableaux de bord BI) : [http://localhost:8088](http://localhost:8088)
     - *Identifiants par défaut : admin / admin*
   - **Kafka UI** (Gestion de Kafka) : [http://localhost:8082](http://localhost:8082)
   - **MinIO Console** (Data Lake) : [http://localhost:9001](http://localhost:9001)
     - *Identifiants par défaut : minioadmin / minioadmin*
   - **Spark Master UI** : [http://localhost:8080](http://localhost:8080)

4. **Lancer le pipeline :**
   - Allez sur l'interface d'Airflow.
   - Activez le DAG nommé `news_analytics_pipeline`.
   - Cliquez sur "Trigger DAG" pour lancer la collecte et le traitement manuellement.

### Arrêter le projet
Pour arrêter les conteneurs sans perdre les données :
```bash
docker-compose down
```

---

## 🏗️ L'architecture du projet et comment il travaille

Le projet suit un flux de données de bout en bout (ETL / ELT) structuré selon l'**Architecture Médaillon** :

1. **Ingestion (Scraping & Kafka) :**
   - Des scripts Python (scrapers) extraient les données de divers sites d'actualités.
   - Les articles bruts sont envoyés en temps réel dans des topics **Kafka** (système de messagerie).

2. **Couche Bronze (Data Lake - Données brutes) :**
   - Un script (Consumer) lit les messages depuis Kafka et les stocke dans **MinIO** (un stockage objet compatible S3) dans un bucket `bronze`. Les données sont conservées dans leur format d'origine.

3. **Couche Silver (Traitement - Données filtrées et nettoyées) :**
   - Des jobs **Apache Spark** récupèrent les données de la couche Bronze.
   - Ils nettoient les données, gèrent les valeurs manquantes, uniformisent les schémas et stockent les résultats dans le bucket `silver`.

4. **Couche Gold (Agrégation - Données prêtes pour l'analyse) :**
   - Un autre job **Spark** transforme les données Silver pour créer des agrégations, extraire des entités (NLP) ou préparer des modèles métier spécifiques. Le résultat est stocké dans le bucket `gold`.
   - Des vérifications de qualité (Quality Checks) sont effectuées pour s'assurer de l'intégrité des données.

5. **Data Warehouse (PostgreSQL) :**
   - Les données raffinées des couches Silver/Gold sont chargées dans la base de données relationnelle **PostgreSQL** (`news_dw`). Ce Warehouse sert de source de vérité pour l'analytique.

6. **Orchestration (Airflow) :**
   - **Apache Airflow** supervise tout ce processus grâce au DAG `news_analytics_pipeline`, déclenchant les tâches dans le bon ordre (Scraping -> Kafka to Bronze -> Bronze to Silver -> Silver to Gold -> Load to DW).

7. **Visualisation (BI & Dashboards) :**
   - **Apache Superset** se connecte au Data Warehouse (PostgreSQL) pour générer des tableaux de bord interactifs et afficher les métriques clés.

---

## 🛠️ Les technologies utilisées

- **Docker & Docker Compose** : Conteneurisation pour garantir que l'environnement est reproductible et isolé.
- **Apache Kafka & Zookeeper** : Plateforme de streaming d'événements distribuée pour l'ingestion à haut débit.
- **Apache Spark** (Master & Workers) : Moteur de traitement de données distribué pour les transformations lourdes (ETL).
- **MinIO** : Stockage objet (Data Lake) jouant le rôle de stockage persistant pour les couches Bronze, Silver et Gold.
- **PostgreSQL** : Base de données relationnelle servant de Data Warehouse.
- **Apache Airflow** : Planificateur et orchestrateur de workflows (DAGs).
- **Python** : Langage principal utilisé pour l'écriture des Scrapers, des jobs Spark (PySpark) et des DAGs Airflow.
- **Apache Superset** : Plateforme d'exploration de données et de Business Intelligence.
- **Redis** : Utilisé généralement comme broker/cache (souvent associé à Airflow ou Celery).
