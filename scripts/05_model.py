"""
Week 4: train and evaluate the chart-survival classifiers with Spark MLlib.

Question: on the day a song debuts, can we tell whether it will still be in
the Top 200 one week later?

Split by time, never at random: train on songs that debuted 2017-2019, test on
songs that debuted in 2020. Because IDs are merged per song (04_features.py),
each song sits entirely on one side of the split.

Models (all regions)
    0. Baseline: logistic regression on debut rank only
    1. Logistic regression, all debut-day chart features
    2. Random forest
    3. Gradient-boosted trees, tuned with TrainValidationSplit
Audio test (songs with audio features only, same rows for both)
    4. GBT chart-only   vs   5. GBT chart + audio

Reads   data/parquet/features
Writes  models/gbt_chart               (used by the streaming script)
        data/parquet/test_predictions
        docs/model_metrics.json, docs/model_report.md
        docs/figures/fig7_model_comparison.png, fig8_roc_curves.png,
                     fig9_feature_importance.png

Run from the project folder:   python scripts\\05_model.py
Short on time?                 python scripts\\05_model.py --quick   (skips tuning)
"""
import json
import sys
import time
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import (GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (OneHotEncoder, StandardScaler, StringIndexer,
                                VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import functions as F

from spark_session import get_spark
from text_utils import AUDIO_COLS, BLACK, DOCS, FIGS, FOCUS, GREEN, GREY, MODELS, PQ

QUICK = "--quick" in sys.argv
LABEL = "survived_7d"
CHART = ["debut_rank", "log_streams", "streams_vs_cutoff", "debut_dow", "is_friday",
         "debuts_that_day", "same_artist_debuts", "is_collab",
         "artist_prior_songs", "artist_prior_surv", "artist_prior_best_debut"]
AUDIO = AUDIO_COLS + ["mode", "explicit", "duration_min"]
SEED = 644

plt.rcParams.update({"figure.dpi": 150, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 10})


def pipeline(num_cols, clf, scale=False, use_region=True):
    stages, inputs = [], list(num_cols)
    if use_region:
        stages += [StringIndexer(inputCol="region", outputCol="region_idx", handleInvalid="keep"),
                   OneHotEncoder(inputCols=["region_idx"], outputCols=["region_vec"])]
        inputs.append("region_vec")
    out = "raw_features" if scale else "features"
    stages.append(VectorAssembler(inputCols=inputs, outputCol=out, handleInvalid="keep"))
    if scale:
        stages.append(StandardScaler(inputCol="raw_features", outputCol="features"))
    return Pipeline(stages=stages + [clf])


def evaluate(pred):
    """All the metrics for one model's test predictions (threshold 0.5)."""
    auc = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderROC").evaluate(pred)
    pr = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR").evaluate(pred)
    c = pred.agg(
        F.sum(((F.col("prediction") == 1) & (F.col(LABEL) == 1)).cast("int")).alias("tp"),
        F.sum(((F.col("prediction") == 1) & (F.col(LABEL) == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("prediction") == 0) & (F.col(LABEL) == 1)).cast("int")).alias("fn"),
        F.sum(((F.col("prediction") == 0) & (F.col(LABEL) == 0)).cast("int")).alias("tn")).first()
    tp, fp, fn, tn = (int(c[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    n = tp + fp + fn + tn
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    return {"auc_roc": auc, "auc_pr": pr, "accuracy": (tp + tn) / n, "precision": prec,
            "recall": rec, "f1": 2 * prec * rec / (prec + rec) if prec + rec else 0.0,
            "tp": tp, "fp": fp, "fn": fn, "tn": tn, "n": n}


def roc_points(pred, max_rows=200_000):
    pdf = (pred.select(vector_to_array("probability")[1].alias("p"), F.col(LABEL).alias("y"))
               .limit(max_rows).toPandas().sort_values("p", ascending=False))
    y = pdf.y.values
    tpr = np.concatenate([[0], np.cumsum(y) / max(y.sum(), 1)])
    fpr = np.concatenate([[0], np.cumsum(1 - y) / max((1 - y).sum(), 1)])
    return fpr, tpr


def importances(model, df, top=15):
    """Map the tree model's importance vector back to readable feature names."""
    fitted = model.stages[-1]
    attrs = df.schema["features"].metadata["ml_attr"]["attrs"]
    names = {a["idx"]: a["name"] for group in attrs.values() for a in group}
    agg = {}
    for i, v in enumerate(fitted.featureImportances.toArray()):
        name = names.get(i, f"f{i}")
        name = "region" if name.startswith("region_vec") else name
        agg[name] = agg.get(name, 0.0) + float(v)
    return sorted(agg.items(), key=lambda kv: -kv[1])[:top]


def main():
    t0 = time.time()
    spark = get_spark("BillboardHits-Model")
    FIGS.mkdir(parents=True, exist_ok=True)

    data = (spark.read.parquet(str(PQ / "features"))
            .filter(~F.col("left_censored") & F.col(LABEL).isNotNull()
                    & F.col("debut_year").between(2017, 2020))
            .fillna(0, subset=["log_streams", "streams_vs_cutoff"]))
    # Fewer songs survive than drop, so weight each class equally during training
    # (otherwise the models learn to say "drops" almost every time).
    pos_rate = data.filter(F.col("debut_year") <= 2019).agg(F.avg(LABEL)).first()[0]
    data = data.withColumn("w", F.when(F.col(LABEL) == 1, 0.5 / pos_rate)
                                 .otherwise(0.5 / (1 - pos_rate)))
    train = data.filter(F.col("debut_year") <= 2019).cache()
    test = data.filter(F.col("debut_year") == 2020).cache()
    n_train, n_test = train.count(), test.count()
    base_rate = train.agg(F.avg(LABEL)).first()[0]
    test_rate = test.agg(F.avg(LABEL)).first()[0]
    print(f"Train {n_train:,} rows (2017-19), test {n_test:,} rows (2020)")

    results, rocs, fitted = {}, {}, {}

    def run(name, pipe, tr=train, te=test):
        s = time.time()
        model = pipe.fit(tr)
        pred = model.transform(te).cache()
        m = evaluate(pred)
        m["train_seconds"] = round(time.time() - s, 1)
        results[name], rocs[name], fitted[name] = m, roc_points(pred), model
        print(f"  {name}: AUC {m['auc_roc']:.3f}  F1 {m['f1']:.3f}  ({m['train_seconds']}s)")
        return model, pred

    print("Training models on all regions...")
    run("Baseline (debut rank only)",
        pipeline(["debut_rank"], LogisticRegression(labelCol=LABEL, weightCol="w"), use_region=False))
    run("Logistic regression",
        pipeline(CHART, LogisticRegression(labelCol=LABEL, weightCol="w", maxIter=50, regParam=0.01), scale=True))
    run("Random forest",
        pipeline(CHART, RandomForestClassifier(labelCol=LABEL, weightCol="w", numTrees=60, maxDepth=8, seed=SEED)))

    # ----------------------------------------------- tuned gradient-boosted trees
    gbt = GBTClassifier(labelCol=LABEL, weightCol="w", seed=SEED, maxIter=40)
    if QUICK:
        best_params = {"maxDepth": 5, "stepSize": 0.1}
        tuning = "skipped (--quick)"
    else:
        print("Tuning GBT (TrainValidationSplit, 4 settings)...")
        grid = (ParamGridBuilder().addGrid(gbt.maxDepth, [4, 6])
                .addGrid(gbt.stepSize, [0.1, 0.2]).build())
        tvs = TrainValidationSplit(estimator=pipeline(CHART, gbt), estimatorParamMaps=grid,
                                   evaluator=BinaryClassificationEvaluator(labelCol=LABEL),
                                   trainRatio=0.8, seed=SEED, parallelism=2)
        tv_model = tvs.fit(train)
        scores = list(zip(grid, tv_model.validationMetrics))
        best_map = max(scores, key=lambda s: s[1])[0]
        best_params = {p.name: v for p, v in best_map.items()}
        tuning = "; ".join(f"maxDepth={pm[gbt.maxDepth]}, stepSize={pm[gbt.stepSize]}: "
                           f"validation AUC {sc:.3f}" for pm, sc in scores)
        print(f"  best: {best_params}")

    def tuned_gbt():
        return GBTClassifier(labelCol=LABEL, weightCol="w", seed=SEED, maxIter=40, **best_params)

    gbt_model, gbt_pred = run("Gradient-boosted trees (tuned)", pipeline(CHART, tuned_gbt()))
    gbt_model.write().overwrite().save(str(MODELS / "gbt_chart"))
    (gbt_pred.select("region", "song_key", "title", "artist", "debut_date", "debut_rank",
                     LABEL, "prediction", vector_to_array("probability")[1].alias("p_survive"))
             .coalesce(1).write.mode("overwrite").parquet(str(PQ / "test_predictions")))

    # Per-market performance of the tuned model
    by_region = {}
    for reg in FOCUS:
        sub = gbt_pred.filter(F.col("region") == reg)
        if sub.count() > 0 and sub.select(LABEL).distinct().count() == 2:
            by_region[reg] = evaluate(sub)

    # -------------------------------------- does audio help? (same rows both ways)
    print("Audio comparison on songs with audio features...")
    tr_a, te_a = train.filter("has_audio").cache(), test.filter("has_audio").cache()
    audio_rows = {"train": tr_a.count(), "test": te_a.count()}
    run("Audio subset: chart only", pipeline(CHART, tuned_gbt()), tr_a, te_a)
    audio_model, _ = run("Audio subset: chart + audio", pipeline(CHART + AUDIO, tuned_gbt()), tr_a, te_a)

    imp_chart = importances(gbt_model, gbt_model.transform(test.limit(1)))
    imp_audio = importances(audio_model, audio_model.transform(te_a.limit(1)))

    # ---------------------------------------------------------------- figures
    main_names = ["Baseline (debut rank only)", "Logistic regression", "Random forest",
                  "Gradient-boosted trees (tuned)"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), gridspec_kw={"width_ratios": [2, 1]})
    for ax, names, title in [(axes[0], main_names, f"All regions (test: {n_test:,} 2020 debuts)"),
                             (axes[1], ["Audio subset: chart only", "Audio subset: chart + audio"],
                              f"Songs with audio ({audio_rows['test']:,})")]:
        x = np.arange(len(names))
        for k, (metric, col) in enumerate([("auc_roc", GREEN), ("f1", BLACK)]):
            vals = [results[n][metric] for n in names]
            b = ax.bar(x + (k - 0.5) * 0.38, vals, 0.38, color=col,
                       label="AUC" if metric == "auc_roc" else "F1")
            ax.bar_label(b, labels=[f"{v:.2f}" for v in vals], fontsize=8)
        ax.set_xticks(x, [n.replace("Audio subset: ", "").replace(" (", "\n(") for n in names],
                      fontsize=8)
        ax.set_ylim(0, 1.05)
        ax.set_title(title, fontsize=10)
    axes[0].legend(frameon=False, loc="upper left")
    fig.suptitle("Model performance on 2020 debuts")
    fig.tight_layout(); fig.savefig(FIGS / "fig7_model_comparison.png", bbox_inches="tight"); plt.close(fig)

    fig, ax = plt.subplots(figsize=(5.5, 4.6))
    styles = {main_names[0]: (GREY, "--"), main_names[1]: (BLACK, ":"),
              main_names[2]: ("#5A8F6B", "-."), main_names[3]: (GREEN, "-")}
    for n, (col, ls) in styles.items():
        fpr, tpr = rocs[n]
        ax.plot(fpr, tpr, color=col, ls=ls, lw=2, label=f"{n} (AUC {results[n]['auc_roc']:.2f})")
    ax.plot([0, 1], [0, 1], color="#DDDDDD", lw=1)
    ax.set_xlabel("False positive rate"); ax.set_ylabel("True positive rate")
    ax.set_title("ROC curves, 2020 test set")
    ax.legend(frameon=False, fontsize=7, loc="lower right")
    fig.tight_layout(); fig.savefig(FIGS / "fig8_roc_curves.png", bbox_inches="tight"); plt.close(fig)

    fig, ax = plt.subplots(figsize=(7, 4.6))
    names = [n for n, _ in imp_audio][::-1]
    vals = [v for _, v in imp_audio][::-1]
    ax.barh(names, vals, color=[GREY if n in AUDIO else GREEN for n in names])
    ax.set_xlabel("Share of total importance")
    ax.set_title("What drives the prediction (GBT, chart + audio)")
    ax.legend(handles=[plt.Rectangle((0, 0), 1, 1, color=GREEN), plt.Rectangle((0, 0), 1, 1, color=GREY)],
              labels=["Chart / artist feature", "Audio feature"], frameon=False, loc="lower right")
    fig.tight_layout(); fig.savefig(FIGS / "fig9_feature_importance.png", bbox_inches="tight"); plt.close(fig)

    # ---------------------------------------------------------------- outputs
    audio_share = sum(v for n, v in imp_audio if n in AUDIO)
    out = {"generated": f"{datetime.now():%Y-%m-%d %H:%M}",
           "train_rows": n_train, "test_rows": n_test,
           "train_survival_rate": base_rate, "test_survival_rate": test_rate,
           "majority_class_accuracy": max(test_rate, 1 - test_rate),
           "audio_rows": audio_rows, "gbt_best_params": best_params, "tuning": tuning,
           "models": results, "gbt_by_region": by_region,
           "importance_chart_model": imp_chart, "importance_audio_model": imp_audio,
           "audio_importance_share": audio_share,
           "run_minutes": round((time.time() - t0) / 60, 1)}
    (DOCS / "model_metrics.json").write_text(json.dumps(out, indent=2), encoding="utf-8")

    rep = [f"# Week 4: model results\n\nGenerated {out['generated']}.\n",
           f"- Train: {n_train:,} debuts from 2017-2019 ({base_rate:.1%} survived 7 days)",
           f"- Test: {n_test:,} debuts from 2020 ({test_rate:.1%} survived 7 days)",
           f"- Always guessing the majority class would score {out['majority_class_accuracy']:.1%} accuracy",
           "- Classes weighted equally in training (balanced class weights)",
           f"- GBT tuning: {tuning}", f"- Chosen: {best_params}\n",
           "| Model | AUC-ROC | AUC-PR | Accuracy | Precision | Recall | F1 |", "|---|---|---|---|---|---|---|"]
    for n, m in results.items():
        rep.append(f"| {n} | {m['auc_roc']:.3f} | {m['auc_pr']:.3f} | {m['accuracy']:.1%} | "
                   f"{m['precision']:.1%} | {m['recall']:.1%} | {m['f1']:.3f} |")
    g = results["Gradient-boosted trees (tuned)"]
    rep += ["", "Confusion matrix, tuned GBT (rows = actual):\n",
            "| | Predicted survive | Predicted drop |", "|---|---|---|",
            f"| Survived | {g['tp']:,} | {g['fn']:,} |", f"| Dropped | {g['fp']:,} | {g['tn']:,} |", ""]
    rep += [f"- {r}: AUC {m['auc_roc']:.3f}, accuracy {m['accuracy']:.1%}, F1 {m['f1']:.3f} "
            f"({m['n']:,} debuts)" for r, m in by_region.items()]
    rep += ["", f"Audio subset: {audio_rows['train']:,} train / {audio_rows['test']:,} test rows. "
            f"Audio features hold {audio_share:.1%} of the chart + audio model's importance.\n",
            "Top features (chart + audio model):"]
    rep += [f"- {n}: {v:.3f}" for n, v in imp_audio[:10]]
    rep += ["", f"Run time: {out['run_minutes']} minutes."]
    (DOCS / "model_report.md").write_text("\n".join(rep), encoding="utf-8")
    print("\n".join(rep))
    spark.stop()


if __name__ == "__main__":
    main()
