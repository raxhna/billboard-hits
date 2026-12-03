# Week 4: model results

Generated 2026-12-03 15:44.

- Train: 172,347 debuts from 2017-2019 (47.8% survived 7 days)
- Test: 65,064 debuts from 2020 (44.7% survived 7 days)
- Always guessing the majority class would score 55.3% accuracy
- Classes weighted equally in training (balanced class weights)
- GBT tuning: maxDepth=4, stepSize=0.1: validation AUC 0.830; maxDepth=4, stepSize=0.2: validation AUC 0.837; maxDepth=6, stepSize=0.1: validation AUC 0.842; maxDepth=6, stepSize=0.2: validation AUC 0.848
- Chosen: {'maxDepth': 6, 'stepSize': 0.2}

| Model | AUC-ROC | AUC-PR | Accuracy | Precision | Recall | F1 |
|---|---|---|---|---|---|---|
| Baseline (debut rank only) | 0.654 | 0.684 | 59.2% | 53.7% | 63.9% | 0.584 |
| Logistic regression | 0.818 | 0.799 | 73.1% | 69.4% | 71.2% | 0.703 |
| Random forest | 0.843 | 0.810 | 75.8% | 70.0% | 80.4% | 0.748 |
| Gradient-boosted trees (tuned) | 0.858 | 0.832 | 76.7% | 71.4% | 79.8% | 0.754 |
| Audio subset: chart only | 0.842 | 0.896 | 76.9% | 77.4% | 88.4% | 0.825 |
| Audio subset: chart + audio | 0.844 | 0.897 | 76.8% | 77.7% | 87.7% | 0.824 |

Confusion matrix, tuned GBT (rows = actual):

| | Predicted survive | Predicted drop |
|---|---|---|
| Survived | 23,222 | 5,885 |
| Dropped | 9,301 | 26,656 |

- Global: AUC 0.868, accuracy 78.7%, F1 0.753 (1,373 debuts)
- United States: AUC 0.896, accuracy 80.6%, F1 0.738 (1,726 debuts)

Audio subset: 95,901 train / 35,178 test rows. Audio features hold 31.5% of the chart + audio model's importance.

Top features (chart + audio model):
- streams_vs_cutoff: 0.194
- debuts_that_day: 0.101
- region: 0.065
- same_artist_debuts: 0.063
- debut_dow: 0.057
- danceability: 0.052
- speechiness: 0.046
- loudness: 0.042
- valence: 0.042
- artist_prior_surv: 0.038

Run time: 2.7 minutes.