# Week 3: song merge, label and features

Generated 2026-12-03 15:39.

## 1. Merging Spotify IDs into songs

- Distinct songs (title + lead artist): 102,879
- Songs with more than one Spotify ID: 13,817 (13.4%); most IDs for one song: 23
- Debuts counted by ID: 358,048 -> by song: 298,745 (16.6% were repeat IDs, now removed)
- Songs with the most IDs:
  - Sensacion Del Bloque - De La Ghetto: 23 IDs
  - Sick Boy - The Chainsmokers: 10 IDs
  - What Lovers Do (feat. SZA) - Maroon 5: 9 IDs
  - My Only Wish (This Year) - Britney Spears: 7 IDs
  - Boogieman (feat. Salmo) - Ghali: 7 IDs

## 2. Label: still in the Top 200 seven chart days after debut

| Region | Debuts | Gone next day | Survived 7 days |
|---|---|---|---|
| Global | 6,061 | 32.6% | 45.7% |
| United States | 7,517 | 30.2% | 39.3% |

## 3. Modeling rows (debuts 2017-2020, label known)

| Debut year | Rows | Survival rate | With audio |
|---|---|---|---|
| 2017 | 56,691 | 45.5% | 57.5% |
| 2018 | 61,151 | 46.5% | 53.5% |
| 2019 | 54,505 | 51.8% | 56.2% |
| 2020 | 65,064 | 44.7% | 54.1% |

Total modeling rows: 237,411 across 68 regions.

## 4. Market comparison (all regions)

- Calmest market: El Salvador (1.4 new songs/day, 57% survive a week)
- Most volatile: Switzerland (4.9 new songs/day, 40% survive a week)
- Global: 3.3 new songs/day (#19 most volatile of 69), 46% survive a week
- United States: 4.1 new songs/day (#10 most volatile of 69), 39% survive a week

Run time: 1.9 minutes.