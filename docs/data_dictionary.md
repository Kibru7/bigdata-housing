# Data Dictionary (Week 2)

## Sources
| Source | Type | Format | Real or synthetic |
|---|---|---|---|
| Kaggle House Prices (Ames) – `train.csv` | Structured | CSV, 1,460 rows × 81 cols | Real |
| Zillow ZHVI – `zhvi.csv` | Structured | CSV, wide (1 column per month) | Real |
| `neighborhood_profile.json` | Semi-structured | Nested JSON array (~25 records) | **Synthetic** (seed 42, independent of price) |
| `listings.jsonl` | Unstructured text | JSON lines, 1 per property | **Synthetic** (built from property attributes) |
| `neighborhoods.geojson` | Semi-structured | GeoJSON polygons | **Synthetic** placeholder squares |

## Processed table `data/processed/housing`
Original Kaggle columns are renamed to snake_case (`GrLivArea` → `gr_liv_area`, `1stFlrSF` → `first_flr_sf`).
The columns added by the pipeline:

| Column | Meaning | Source stage |
|---|---|---|
| `year_month` | Sale month, `YYYY-MM` (join key to Zillow) | 02 clean |
| `lot_frontage_missing`, `mas_vnr_area_missing`, `garage_yr_blt_missing` | 1 if the value was truly missing (left as null) | 02 clean |
| `is_outlier` | 1 if `gr_liv_area` > 4000 sq ft (flagged, not deleted) | 02 clean |
| `zhvi_at_sale` | Zillow home-value index for the region in the sale month | 03 join |
| `crime_rate`, `violent_share` | Crime per 1,000 residents / share of violent crime (synthetic) | 03 join |
| `school_rating`, `num_schools` | Average school rating 0–10 / number of schools (synthetic) | 03 join |
| `word_count` | Words in the listing text after stop-word removal | 02 clean |
| `txt_renovated`, `txt_garage`, `txt_view`, `txt_fireplace`, `txt_pool` | 1 if the listing text mentions the word | 02 clean |
| `log_price` | `ln(sale_price)` – candidate model target | 03 enrich |
| `price_per_sqft` | `sale_price / gr_liv_area` (BI only – **do not use as a model feature**, it contains the target) | 03 enrich |
| `house_age`, `years_since_remodel` | Years between sale and construction / remodel | 03 enrich |
| `total_sqft` | Basement + 1st floor + 2nd floor area | 03 enrich |
| `total_baths` | Full + 0.5·half baths, including basement | 03 enrich |
| `has_garage`, `has_pool` | 1 if the house has one | 03 enrich |

## Missing-value rules
| Case | Rule |
|---|---|
| `NA` in alley, basement, fireplace, garage, pool, fence, misc-feature columns | Means "none" → category `None` |
| `NA` elsewhere (`lot_frontage`, `mas_vnr_area`, `mas_vnr_type`, `electrical`, `garage_yr_blt`) | Kept as null + flag column |
| Median/mode imputation | **Not done in ETL.** Done in the Week 4 ML pipeline, fitted on the training split only (prevents leakage) |

## Other output tables (`data/processed/`)
`neighborhood_summary` (per-neighborhood KPIs + geometry), `monthly_summary` (sales and median price per month + Zillow index), `neighborhood_geo`, and `csv/` copies for Power BI / Tableau / Dash.
