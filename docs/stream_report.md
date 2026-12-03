# Week 5: streaming simulation

Generated 2026-12-03 15:47.

- Replayed 90 chart days (2020-01-01 to 2020-03-30) for Global, United States: 36,000 chart rows, one day per micro-batch
- Total time 80s; median batch 0.3s (the 0.5s gap between files is the simulated arrival time)
- New entries detected: 838; debuts scored by the model: 838
- Live accuracy once the outcome was known: 78.9%, AUC 0.871, precision 74.9%, recall 75.6%

Busiest days:
- 2020-01-17 United States: 52 new entries, 23 predicted to survive
- 2020-02-14 United States: 51 new entries, 15 predicted to survive
- 2020-01-17 Global: 46 new entries, 15 predicted to survive

Sample of the batch log (Global):

| Date | Songs | New | Predicted survivors | Dropped off | Biggest climber |
|---|---|---|---|---|---|
| 2020-01-01 | 200 | 5 | 3 | 0 |  |
| 2020-01-02 | 200 | 0 | 0 | 29 |  |
| 2020-01-03 | 200 | 3 | 3 | 5 | Say So (#73, 7-day avg 112) |
| 2020-01-04 | 200 | 0 | 0 | 6 | A Gente Fez Amor - Ao Vivo (#127, 7-day avg 167) |
| 2020-01-05 | 200 | 1 | 1 | 5 | A Gente Fez Amor - Ao Vivo (#125, 7-day avg 158) |
| 2020-01-06 | 200 | 2 | 2 | 6 | Say So (#54, 7-day avg 86) |
| 2020-01-07 | 200 | 1 | 1 | 2 | TOES (feat. Lil Baby & Moneybagg Yo) (#129, 7-day avg 158) |
| 2020-01-08 | 200 | 1 | 1 | 3 | TOES (feat. Lil Baby & Moneybagg Yo) (#125, 7-day avg 153) |
| 2020-01-09 | 200 | 0 | 0 | 2 | TOES (feat. Lil Baby & Moneybagg Yo) (#118, 7-day avg 143) |
| 2020-01-10 | 200 | 20 | 8 | 20 | Look At Her Now (#30, 7-day avg 81) |