# Evidence from the live run on Ayman's PC (2026-11-21/22)

Files copied as they are from the running cluster (HDFS, PostgreSQL, container logs), not regenerated.
Commands and context are in `docs/runtime-lock.md`.

| File | Source | What it shows |
|---|---|---|
| `model_v001/comparison.csv` | `hdfs:///smartpredict/models/metadata/v001/comparison.csv` | All 11 candidates on the 60 grouped validation snapshots: B0 median (RMSE 62.23), LinearRegression (diverged, RMSE ~1.04e7), RandomForest (23.34) and the 8 GBT settings (22.37 to 24.45); fit time per candidate |
| `model_v001/manifest.json` | same folder | Frozen v001 manifest: GBTRegressor maxDepth 5 / maxIter 60 / stepSize 0.05, feature hash `05ad82b0...`, cap 125, split seed 42 |
| `model_v001/metrics.json` | same folder | Validation RMSE 22.37 / MAE 17.14 (60 snapshots); official test RMSE 17.23 / MAE 12.77 (100 terminal engines) |
| `model_v001/predictions_test.csv` | same folder | Per-engine official test: last observed cycle, official RUL, capped target, raw and clamped prediction |
| `kpi_snapshot_164.csv` | PostgreSQL `batch_kpis`, snapshot `d0e91350...` | The 164 KPI rows published from merged `main` on 2026-11-22 |
| `logs/archive_v1.log` | `docker logs spark-archive`, `[archive_v1]` lines | Received / rejected counts per micro-batch since the container was created (19:34Z on 2026-11-21), including the 4/4 rejected events on 2026-11-22. Before the logging fixes (runtime-lock issues 2 and 8), some batches were not printed, so these lines do **not** add up to the Bronze total: the authoritative counts come from `infra/healthchecks/bronze_count.py` (runtime-lock) |
| `logs/inference_v1.log` | `docker logs spark-inference`, `[inference_v1]` lines | Model load, every scored micro-batch, checkpoint resume and the 4/4 rejected contract-breaking events |
| `logs/contract_negative_events.txt` | Sent with `kafka-console-producer.sh` | The 4 synthetic contract-breaking events (key and JSON) used for the PR #7 live check |
| `logs/kpi_main_run.log` | `spark-client` output | KPI job and publication from merged `main`: 164 rows, snapshot id |
| `dashboard_full_test_run.jpg` | Streamlit capture on :8501 | Dashboard after the full test replay (100 engines) |

Values are SYNTHETIC only in `contract_negative_events.txt`; everything else comes from the NASA FD001
run. No `.env` value or password appears in these files.

## Run du 17 décembre 2026

| Fichier | Contenu |
| --- | --- |
| `live_run_2026-12-17.md` | Reprise après 3 semaines d'arrêt, replay régulier, latence, diagnostic de la régression linéaire |
| `dashboard_2026-12-17.jpg`, `spark_master_2026-12-17.jpg` | Captures du tableau de bord (moteur 49) et du master Spark |
| `model_v001/feature_importances.csv` | Importances lues dans le `PipelineModel` v001 |
| `scripts/` | Scripts de lecture seule qui ont produit le diagnostic et les importances |

## Run du 26 décembre 2026 : EDA et R²

Cluster redémarré sur les mêmes volumes ; `spark-archive` et `spark-inference` arrêtés pendant les jobs batch (cœurs libérés), puis laissés arrêtés. Aucun modèle réentraîné, `v001` et son registre sont inchangés.

| Fichier | Contenu |
| --- | --- |
| `eda/describe.csv` | Statistiques par division (`train`, `test`) et par variable : effectif, moyenne, écart type, min, quartiles, max, valeurs manquantes, valeurs hors IQR |
| `eda/corr_rul.csv`, `eda/corr_matrix.csv` | Corrélation de Pearson de chaque variable avec le RUL plafonné ; matrice entre les 18 variables non constantes (format long) |
| `eda/lifetimes.csv`, `eda/rul_histogram.csv`, `eda/sensor_by_rul.csv` | Durée observée par moteur, répartition du RUL par classe de 10 cycles (dont les lignes au plafond), moyenne et déciles de chaque capteur par classe de RUL |
| `logs/eda_run.log` | Sortie du job `batch/eda.py` (6 résultats écrits sous `hdfs:///smartpredict/gold/eda/`) |
| `model_v001/comparison_r2.csv` | RMSE, MAE et R² des 11 candidats de `comparison.csv` plus la variante 1 bis, mêmes 60 points de validation ; RMSE et MAE identiques à `comparison.csv` |
| `logs/r2_runs.log` | Sorties de `scripts/r2_validation.py` (validation) et `scripts/r2_official_evaluation.py` (test officiel, R² = 0,8151, lu dans `predictions_test.csv`) |

`batch/train_models.py` et `batch/evaluate.py` calculent désormais aussi le R² (`validation_r2`, `test_r2` dans `metrics.json`) ; le modèle gelé `v001` a été évalué avant ce changement, d'où ces deux scripts de lecture seule.
