# Draft fixtures

| File | Source |
|---|---|
| `raw/nba/draft/json/2025.json` | ESPN's 2025 NBA draft (59 picks), captured 2026-12-22 with hoopR-nba-raw's scraper after its fix (#9) |
| `r_output/draft_2025.parquet` | `R/espn_nba_08_draft_creation.R` run on that capture with its publisher stubbed (59 rows, 35 columns) |

Neither is the published 2025 file. The raw store's `2025.json` held the 2026 draft (the endpoint ignored the old
request's year), and both builds joined prospects by rank, so the published files name the wrong players.
