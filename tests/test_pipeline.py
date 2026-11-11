"""
Tests unitaires — Pipeline ML Spark (train_spark_ml.py)

Vérifie que :
  - Le Pipeline contient les bonnes étapes dans le bon ordre
  - Les métriques sont dans des plages valides [0, 1]
  - La matrice de confusion est cohérente (TP + FP + FN + TN = total)
  - Le modèle peut fit + transform sans erreur
"""
import pytest

pytestmark = pytest.mark.spark


def _build_pipeline(classifier):
    """Réplique build_pipeline() de train_spark_ml.py."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import (
        StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler,
    )

    CATEGORICAL_FEATURES = ["airline", "origin_airport", "destination_airport"]
    NUMERIC_FEATURES = [
        "distance", "scheduled_time",
        "hour_sin", "hour_cos", "month_sin", "month_cos",
        "dow_sin", "dow_cos", "is_peak_hour", "is_weekend",
        "estimated_speed_mph",
        "hist_airline_delay_rate", "hist_origin_delay_rate",
    ]

    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        for c in CATEGORICAL_FEATURES
    ]
    encoder = OneHotEncoder(
        inputCols  = [f"{c}_idx" for c in CATEGORICAL_FEATURES],
        outputCols = [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        handleInvalid="keep",
    )
    all_feature_cols = NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES]
    assembler = VectorAssembler(
        inputCols=all_feature_cols, outputCol="raw_features", handleInvalid="skip",
    )
    scaler = StandardScaler(
        inputCol="raw_features", outputCol="features",
        withMean=False, withStd=True,
    )
    return Pipeline(stages=[*indexers, encoder, assembler, scaler, classifier])


def _build_featured_df(df):
    """Ajoute toutes les features + taux historiques constants (pour les tests)."""
    import math
    from pyspark.sql.functions import col, when, lit, sin, cos
    from pyspark.sql.types import IntegerType

    TWO_PI = 2.0 * math.pi
    dep_hour        = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min         = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    return (
        df
        .withColumn("continuous_hour", continuous_hour)
        .withColumn("hour_sin",   sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos",   cos(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("month_sin",  sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos",  cos((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("dow_sin",    sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos",    cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("is_peak_hour", when(
            ((dep_hour >= 7) & (dep_hour <= 9)) |
            ((dep_hour >= 16) & (dep_hour <= 19)), 1.0
        ).otherwise(0.0))
        .withColumn("is_weekend", when(col("day_of_week").isin(6, 7), 1.0).otherwise(0.0))
        .withColumn("estimated_speed_mph", col("distance") / (col("scheduled_time") / 60.0))
        .withColumn("hist_airline_delay_rate", lit(0.195))
        .withColumn("hist_origin_delay_rate",  lit(0.195))
    )


# ---------------------------------------------------------------------------
# Tests structure du Pipeline
# ---------------------------------------------------------------------------

class TestPipelineStructure:

    def test_pipeline_has_string_indexers(self):
        """
        Le Pipeline doit contenir 3 StringIndexers (un par feature catégorielle).
        Les StringIndexers convertissent les chaînes en indices numériques.
        """
        from pyspark.ml.classification import LogisticRegression
        from pyspark.ml.feature import StringIndexer

        lr = LogisticRegression(featuresCol="features", labelCol="is_delayed", maxIter=5)
        pipeline = _build_pipeline(lr)

        indexers = [s for s in pipeline.getStages() if isinstance(s, StringIndexer)]
        assert len(indexers) == 3, f"Attendu 3 StringIndexers, obtenu {len(indexers)}"

    def test_pipeline_has_ohe(self):
        """Le Pipeline doit contenir un OneHotEncoder."""
        from pyspark.ml.classification import LogisticRegression
        from pyspark.ml.feature import OneHotEncoder

        lr = LogisticRegression(featuresCol="features", labelCol="is_delayed", maxIter=5)
        pipeline = _build_pipeline(lr)

        ohe_stages = [s for s in pipeline.getStages() if isinstance(s, OneHotEncoder)]
        assert len(ohe_stages) == 1

    def test_pipeline_has_scaler(self):
        """
        Le Pipeline doit contenir un StandardScaler.
        C'est essentiel pour la Régression Logistique (convergence).
        """
        from pyspark.ml.classification import LogisticRegression
        from pyspark.ml.feature import StandardScaler

        lr = LogisticRegression(featuresCol="features", labelCol="is_delayed", maxIter=5)
        pipeline = _build_pipeline(lr)

        scalers = [s for s in pipeline.getStages() if isinstance(s, StandardScaler)]
        assert len(scalers) == 1

    def test_classifier_is_last_stage(self):
        """
        Le classifieur doit être le dernier étage du Pipeline.
        C'est requis pour que model.transform() renvoie les prédictions.
        """
        from pyspark.ml.classification import RandomForestClassifier

        rf = RandomForestClassifier(featuresCol="features", labelCol="is_delayed",
                                    numTrees=5, maxDepth=3)
        pipeline = _build_pipeline(rf)
        last_stage = pipeline.getStages()[-1]
        assert isinstance(last_stage, RandomForestClassifier)


# ---------------------------------------------------------------------------
# Tests fit + transform du Pipeline
# ---------------------------------------------------------------------------

class TestPipelineFitTransform:

    def test_logistic_regression_fit_predict(self, sample_train_df, sample_test_df):
        """
        Entraîne un LogisticRegression minimal et vérifie que les prédictions
        sont dans {0.0, 1.0} et que la colonne probability est présente.
        """
        from pyspark.ml.classification import LogisticRegression

        train = _build_featured_df(sample_train_df)
        test  = _build_featured_df(sample_test_df)

        lr = LogisticRegression(
            featuresCol="features", labelCol="is_delayed",
            maxIter=10, regParam=0.1,
        )
        model = _build_pipeline(lr).fit(train)
        preds = model.transform(test)

        # Vérifications de base
        assert "prediction" in preds.columns
        assert "probability" in preds.columns

        pred_values = {r["prediction"] for r in preds.select("prediction").collect()}
        assert pred_values.issubset({0.0, 1.0}), f"Prédictions invalides : {pred_values}"

    def test_random_forest_fit_predict(self, sample_train_df, sample_test_df):
        """
        Entraîne un RandomForest minimal — vérifie les colonnes de sortie.
        Le RF est robuste aux hyperparamètres dans les tests (numTrees=10).
        """
        from pyspark.ml.classification import RandomForestClassifier

        train = _build_featured_df(sample_train_df)
        test  = _build_featured_df(sample_test_df)

        rf = RandomForestClassifier(
            featuresCol="features", labelCol="is_delayed",
            numTrees=10, maxDepth=3, seed=42,
        )
        model = _build_pipeline(rf).fit(train)
        preds = model.transform(test)

        assert "prediction" in preds.columns
        assert preds.count() == test.count()

    def test_gbt_fit_predict(self, sample_train_df, sample_test_df):
        """Entraîne un GBTClassifier minimal."""
        from pyspark.ml.classification import GBTClassifier

        train = _build_featured_df(sample_train_df)
        test  = _build_featured_df(sample_test_df)

        gbt = GBTClassifier(
            featuresCol="features", labelCol="is_delayed",
            maxIter=5, maxDepth=3, seed=42,
        )
        model = _build_pipeline(gbt).fit(train)
        preds = model.transform(test)

        assert "prediction" in preds.columns


# ---------------------------------------------------------------------------
# Tests métriques et matrice de confusion
# ---------------------------------------------------------------------------

class TestEvaluationMetrics:

    def _get_predictions(self, sample_train_df, sample_test_df):
        from pyspark.ml.classification import RandomForestClassifier
        train = _build_featured_df(sample_train_df)
        test  = _build_featured_df(sample_test_df)
        rf = RandomForestClassifier(
            featuresCol="features", labelCol="is_delayed",
            numTrees=10, maxDepth=3, seed=42,
        )
        return _build_pipeline(rf).fit(train).transform(test)

    def test_roc_auc_in_range(self, sample_train_df, sample_test_df):
        """
        ROC-AUC doit être dans [0, 1].
        0.5 = aléatoire, 1.0 = parfait.
        Un ROC-AUC < 0.5 indique un bug (prédictions inversées).
        """
        from pyspark.ml.evaluation import BinaryClassificationEvaluator
        preds = self._get_predictions(sample_train_df, sample_test_df)
        evaluator = BinaryClassificationEvaluator(
            labelCol="is_delayed", rawPredictionCol="rawPrediction",
            metricName="areaUnderROC",
        )
        auc = evaluator.evaluate(preds)
        assert 0.0 <= auc <= 1.0, f"ROC-AUC hors [0,1] : {auc}"

    def test_confusion_matrix_sum_equals_total(self, sample_train_df, sample_test_df):
        """
        TP + FP + FN + TN doit être égal au nombre total de prédictions.
        C'est la propriété fondamentale de toute matrice de confusion valide.
        """
        from pyspark.sql.functions import col

        preds = self._get_predictions(sample_train_df, sample_test_df)
        total = preds.count()
        tp = preds.filter((col("prediction") == 1) & (col("is_delayed") == 1)).count()
        fp = preds.filter((col("prediction") == 1) & (col("is_delayed") == 0)).count()
        fn = preds.filter((col("prediction") == 0) & (col("is_delayed") == 1)).count()
        tn = preds.filter((col("prediction") == 0) & (col("is_delayed") == 0)).count()

        assert tp + fp + fn + tn == total, (
            f"TP({tp}) + FP({fp}) + FN({fn}) + TN({tn}) = {tp+fp+fn+tn} ≠ {total}"
        )

    def test_tp_fn_sum_equals_actual_positives(self, sample_train_df, sample_test_df):
        """
        TP + FN = nombre réel de retards (vrais positifs dans le test set).
        Vérifie la cohérence de la matrice de confusion.
        """
        from pyspark.sql.functions import col

        preds = self._get_predictions(sample_train_df, sample_test_df)
        actual_positives = preds.filter(col("is_delayed") == 1).count()
        tp = preds.filter((col("prediction") == 1) & (col("is_delayed") == 1)).count()
        fn = preds.filter((col("prediction") == 0) & (col("is_delayed") == 1)).count()

        assert tp + fn == actual_positives

    def test_precision_recall_in_range(self, sample_train_df, sample_test_df):
        """
        Precision et Recall doivent être dans [0, 1].
        """
        from pyspark.sql.functions import col

        preds = self._get_predictions(sample_train_df, sample_test_df)
        tp = preds.filter((col("prediction") == 1) & (col("is_delayed") == 1)).count()
        fp = preds.filter((col("prediction") == 1) & (col("is_delayed") == 0)).count()
        fn = preds.filter((col("prediction") == 0) & (col("is_delayed") == 1)).count()

        precision = tp / max(tp + fp, 1)
        recall    = tp / max(tp + fn, 1)

        assert 0.0 <= precision <= 1.0
        assert 0.0 <= recall    <= 1.0
