# Sismicité mondiale 2023-2024 : pipeline Big Data sur Onyxia

**Auteurs** : REAL Justin ; ZRIBI Raphaël (Groupe 3)

## Prérequis
- Un compte sur l'instance Onyxia Adaltas (<https://onyxia.adm.adaltas.cloud>) et un service **vscode-python**. Pour l'étape 4 (optionnelle), lancer le service avec, dans l'onglet *Kubernetes*, le rôle `admin`. Pour mesurer aussi Spark à l'étape 03, utiliser le service *vscode-pyspark*.
- L'image fournit `git`, `curl`, `kubectl` et Python ≥ 3.10 (testé avec Python 3.14.7 sur *vscode-pyspark*). Les identifiants S3 `AWS_*` sont injectés automatiquement par Onyxia.
- Les dépendances Python s'installent avec `pip install -r src/requirements.txt` (DuckDB 2.0.1, pandas, pyarrow, boto3).

## Jeu de données
- **Nom** : USGS ComCat, catalogue mondial des séismes de magnitude ≥ 4,5, du 01/01/2023 au 31/12/2024.
- **URL** : <https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime=2023-01-01&endtime=2025-01-01&minmagnitude=4.5&orderby=time-asc>
- **Licence** : domaine public (U.S. Geological Survey, U.S. Government work).
- **Date de téléchargement** : 11/12/2026. Le SHA-256 du fichier est écrit dans `raw/*.metadata.json`.
- **Taille** : 2 649 975 octets (2,65 Mo), soit 14 048 lignes × 22 colonnes au format CSV. S'y ajoute une table de référence créée par l'équipe, `src/reference/region_aliases.csv` (3,5 Ko).

## Problématique
En 2023-2024, la sismicité mondiale de magnitude ≥ 4,5 suit-elle la loi de Gutenberg-Richter avec un b-value proche de 1 ? Quelles régions concentrent l'énergie sismique libérée, et ce classement change-t-il entre 2023 et 2024 ? Les comptages et l'événement majeur sont vérifiés de façon indépendante avec l'API officielle de l'USGS.

## Chemins S3
Bucket `user-j-real-ece`, endpoint `https://s3.seaweedfs.adm.adaltas.cloud` :
- **raw** : `s3://user-j-real-ece/bigdata_project/raw/` (le CSV, `*.metadata.json` et `reference/region_aliases.csv`) ;
- **processed** : `s3://user-j-real-ece/bigdata_project/processed/`, qui contient :
  - `quality/` : le rapport qualité ;
  - `clean/` : `clean.parquet` ;
  - `final/` : les **datasets finaux** `energy_by_region`, `b_value`, `gr_fmd` (Parquet et CSV) et `summary.json` ;
  - `verification/`, `benchmarks/` et `logs/`.

## Reproduction
1. Dans Onyxia, ouvrir *Catalogue* → *vscode-python*, puis *Lancer*. Ouvrir ensuite un terminal dans VSCode.
2. Cloner le dépôt et installer les dépendances :
   `git clone https://github.com/justhein/projet_bigdata_ing5.git && cd projet_bigdata_ing5 && pip install -r src/requirements.txt`
3. Lancer `bash src/run_all.sh`, qui enchaîne quatre étapes :
   - **00** : téléchargement depuis l'USGS et dépôt dans la zone raw de S3 (`mc cp` si `mc` est configuré, sinon boto3) ;
   - **01** : pipeline DuckDB SQL (`src/sql/01..05`), de la zone raw vers la zone processed ;
   - **02** : vérification indépendante avec pandas et l'API USGS, avec un code de sortie ≠ 0 en cas d'échec ;
   - **03** : mesures de performance (CSV/Parquet, DuckDB/pandas/Spark, données ×1 et ×100).

   Le log complet est copié dans `processed/logs/`.
4. Contrôler le contenu du bucket : `python src/common.py ls bigdata_project/` (ou l'explorateur *Mes fichiers* d'Onyxia).
5. *(Optionnel)* Lancer `bash src/04_run_on_k8s.sh`. Ce script rejoue les étapes 01 et 02 dans un **Job Kubernetes** (`k8s/job-pipeline.yaml`). Le code est passé par ConfigMap et les identifiants S3 par Secret. Suivre l'exécution avec `kubectl get jobs,pods -l app=bigdata-project`.

**Relance et reprise :**
- Chaque étape est idempotente : elle écrase ses sorties.
- `bash src/run_all.sh 01 02` reprend sans re-télécharger les données, et `bash src/run_all.sh 02` ne refait que la vérification.
- Le script de l'étape 4 supprime puis recrée le Job.
- Le jeton S3 expire au bout de 12 h. Il faut alors redémarrer le service, puis relancer le script de l'étape 4 pour régénérer le Secret.
- Pour utiliser un autre bucket : `export S3_BUCKET=user-<identifiant>`.
- Si le Job dépasse le quota du namespace, arrêter les autres services Onyxia.
