# Week 2: EDA report

Generated 2026-10-14 20:23.

## Fig 1: first-run length

![](figures/fig1_first_run_length.png)

- Global: 32.1% of debuting songs leave after one day; 10.0% last over 90 days.
- United States: 30.3% of debuting songs leave after one day; 6.8% last over 90 days.

## Fig 2: week-one survival by debut rank (preliminary label)

![](figures/fig2_survival_by_debut_rank.png)

| Region | 1-10 | 11-50 | 51-100 | 101-150 | 151-200 |
|---|---|---|---|---|---|
| Global | 91% | 76% | 43% | 27% | 38% |
| United States | 90% | 66% | 29% | 19% | 27% |

## Fig 3: audio-feature coverage by debut year

![](figures/fig3_audio_coverage_by_year.png)

| Region | Year | Songs | With audio |
|---|---|---|---|
| Global | 2017 | 1,353 | 64% |
| Global | 2018 | 1,575 | 59% |
| Global | 2019 | 1,421 | 67% |
| Global | 2020 | 1,623 | 64% |
| Global | 2021 | 1,377 | 32% |
| United States | 2017 | 1,735 | 53% |
| United States | 2018 | 1,890 | 46% |
| United States | 2019 | 1,668 | 49% |
| United States | 2020 | 2,049 | 46% |
| United States | 2021 | 1,761 | 30% |

## Fig 4: correlations

![](figures/fig4_correlations.png)

Based on 7,332 matched Global + US debuts from 2017-2020.

Strongest links to (log) days on chart:
- debut_rank: -0.27
- danceability: +0.17
- speechiness: +0.09
- instrumentalness: -0.09
- loudness: +0.06

## Fig 5: survivors vs. drop-outs

![](figures/fig5_audio_survivors_vs_dropouts.png)

Songs compared: 7,332 (57.5% survived week one). Gaps under about 0.1 standard deviations are small.

## Fig 6: daily debuts (Global)

![](figures/fig6_daily_debuts_global.png)

Median new entries per day: 2. Busiest days:
- 2018-05-25: 45 debuts, led by A$AP Rocky (15)
- 2019-05-17: 46 debuts, led by Tyler (11)
- 2019-06-07: 47 debuts, led by Jonas Brothers (14)
- 2020-01-17: 52 debuts, led by Eminem (19)
- 2020-05-29: 45 debuts, led by Lady Gaga (15)

## Outliers (Global)

### Longest-charting songs

| Title | Artist | Debut | Debut rank | Peak | Days |
|---|---|---|---|---|---|
| Shape of You | Ed Sheeran | 2017-01-06 | 1 | 1 | 1784 |
| Say You Won't Let Go | James Arthur | 2017-01-01 | 13 | 7 | 1768 |
| Perfect | Ed Sheeran | 2017-03-03 | 10 | 3 | 1738 |
| goosebumps | Travis Scott | 2017-01-01 | 170 | 10 | 1564 |
| Jocelyn Flores | XXXTENTACION | 2017-08-25 | 51 | 2 | 1455 |
| Closer | The Chainsmokers, Halsey | 2017-01-01 | 2 | 2 | 1255 |
| Believer | Imagine Dragons | 2018-07-26 | 74 | 62 | 1241 |
| lovely (with Khalid) | Billie Eilish | 2018-04-20 | 109 | 19 | 1177 |
| Shallow | Lady Gaga, Bradley Cooper | 2018-10-05 | 50 | 2 | 1165 |
| Something Just Like This | The Chainsmokers, Coldplay | 2017-02-24 | 2 | 2 | 1163 |

### Slow burners: debuted below #150 but lasted longest

| Title | Artist | Debut | Debut rank | Peak | Days |
|---|---|---|---|---|---|
| Congratulations | Post Malone, Quavo | 2017-01-24 | 193 | 20 | 906 |
| All of Me | John Legend | 2019-02-13 | 199 | 76 | 847 |
| Dance Monkey | Tones And I | 2019-07-18 | 178 | 1 | 729 |
| Wonderwall - Remastered | Oasis | 2017-01-19 | 170 | 135 | 702 |
| Ride It | Regard | 2019-09-06 | 187 | 12 | 679 |
| Sweet but Psycho | Ava Max | 2018-09-27 | 194 | 5 | 677 |
| Another One Bites The Dust - Remastered 2011 | Queen | 2018-10-27 | 191 | 32 | 600 |
| IDGAF | Dua Lipa | 2017-12-26 | 186 | 3 | 553 |
| death bed (coffee for your head) | Powfu, beabadoobee | 2020-02-14 | 176 | 4 | 552 |
| Location | Khalid | 2017-02-01 | 188 | 33 | 545 |

### One-day wonders: debuted in the top 20, gone the next day

| Title | Artist | Debut | Debut rank | Peak | Days |
|---|---|---|---|---|---|
| Blinding Lights | The Weeknd | 2020-03-20 | 1 | 1 | 1 |
| Circles | Post Malone | 2019-09-06 | 1 | 1 | 1 |
| cardigan | Taylor Swift | 2020-07-24 | 1 | 1 | 1 |
| All The Stars (with SZA) | Kendrick Lamar | 2018-02-09 | 2 | 2 | 17 |
| Psycho (feat. Ty Dolla $ign) | Post Malone | 2018-02-23 | 2 | 2 | 2 |
| Too Good At Goodbyes - Edit | Sam Smith | 2017-09-08 | 3 | 1 | 54 |
| River (feat. Ed Sheeran) | Eminem | 2017-12-15 | 3 | 3 | 8 |
| Hollywood's Bleeding | Post Malone | 2019-09-06 | 4 | 4 | 1 |
| As I Am (feat. Khalid) | Justin Bieber | 2021-03-19 | 4 | 4 | 1 |
| How You Like That | BLACKPINK | 2020-06-26 | 5 | 5 | 1 |

## What this means for modeling (draft notes)

- Class balance: 42.3% of Global + US debuts survive week one, so the classes are imbalanced. Report precision, recall and AUC, not just accuracy.
- Debut rank separates survivors sharply (Fig 2), so early-chart features should be strong. Compare a chart-only model with chart + audio.
- Audio gaps between survivors and drop-outs are modest (Fig 5): expect audio features to add a little, not a lot.
- Limit the model to 2017-2020 debuts because audio coverage collapses in 2021 (Fig 3).
- Release-day spikes (Fig 6) mean many debuts arrive together; album-release context could be a useful week 3 feature (e.g. number of same-artist debuts that day).
