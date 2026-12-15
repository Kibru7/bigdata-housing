"""Generate the 3 semi/unstructured sources (reproducible, seed=42).

  neighborhood_profile.json  nested JSON: crime + schools per neighborhood
  listings.jsonl             one text description per property (JSON lines)
  neighborhoods.geojson      simple square polygons (placeholder for real boundaries)

Everything is flagged "is_synthetic": true.  Crime/school values are drawn
INDEPENDENTLY of price on purpose (no leakage).  To use real data, replace the
files in data/raw/ with real ones in the same schema and skip this script.
"""
import json, math, random, sys
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from config import KAGGLE_CSV, PROFILE_JSON, LISTINGS_JSONL, GEOJSON, SEED

if not KAGGLE_CSV.exists():
    sys.exit(f"Put Kaggle train.csv at {KAGGLE_CSV} first.")

rng = random.Random(SEED)
df = pd.read_csv(KAGGLE_CSV, keep_default_na=False)
hoods = sorted(df["Neighborhood"].str.strip().unique())

# ---------- 1. neighborhood profile (nested JSON) ----------
profile = []
for h in hoods:
    profile.append({
        "neighborhood": h,
        "crime": {"rate_per_1000": round(rng.uniform(5, 60), 1),
                  "violent_share": round(rng.uniform(0.05, 0.30), 2)},
        "schools": {"avg_rating": round(rng.uniform(3, 10), 1),
                    "num_schools": rng.randint(1, 4)},
        "is_synthetic": True,
        "source": f"synthetic, seed={SEED}",
    })
PROFILE_JSON.write_text(json.dumps(profile, indent=2))

# ---------- 2. listing descriptions (JSON lines) ----------
QUAL = {10: "luxurious", 9: "exceptional", 8: "excellent", 7: "very good", 6: "good",
        5: "comfortable", 4: "modest", 3: "fair", 2: "basic", 1: "starter"}
FILLER = ["Quiet street.", "Close to parks.", "Great for families.", "Easy access to the highway.",
          "Walking distance to shops.", "Lovely mature trees.", "Beautiful view from the back.",
          "Freshly painted.", "Move-in ready."]

def num(v, default=0):
    try:
        return float(v)
    except (ValueError, TypeError):
        return default

with open(LISTINGS_JSONL, "w") as f:
    for _, r in df.iterrows():
        q = QUAL.get(int(num(r["OverallQual"], 5)), "comfortable")
        baths = num(r["FullBath"]) + 0.5 * num(r["HalfBath"])
        parts = [f"A {q} {int(num(r['BedroomAbvGr']))}-bedroom home in {r['Neighborhood']}, "
                 f"built in {int(num(r['YearBuilt']))}, with {int(num(r['GrLivArea']))} sq ft of living space "
                 f"and {baths:g} bathrooms."]
        if r["YearRemodAdd"] != r["YearBuilt"]:
            parts.append(f"Renovated in {int(num(r['YearRemodAdd']))}.")
        if r["GarageType"] not in ("NA", ""):
            parts.append(f"{int(num(r['GarageCars']))}-car garage.")
        if r["Fireplaces"] not in ("0", ""):
            parts.append("Cozy fireplace.")
        if r["PoolQC"] not in ("NA", ""):
            parts.append("Private pool.")
        if r["CentralAir"] == "Y":
            parts.append("Central air conditioning.")
        if r["KitchenQual"] in ("Ex", "Gd"):
            parts.append("Updated kitchen.")
        parts += rng.sample(FILLER, rng.randint(1, 2))      # neutral noise phrases
        f.write(json.dumps({"id": int(r["Id"]), "description": " ".join(parts),
                            "is_synthetic": True}) + "\n")

# ---------- 3. GeoJSON (square grid near Ames, IA) ----------
side = math.ceil(math.sqrt(len(hoods)))
lon0, lat0, step = -93.70, 42.00, 0.02
features = []
for i, h in enumerate(hoods):
    x, y = lon0 + (i % side) * step, lat0 + (i // side) * step
    ring = [[x, y], [x + step, y], [x + step, y + step], [x, y + step], [x, y]]
    features.append({"type": "Feature",
                     "properties": {"neighborhood": h, "is_synthetic": True},
                     "geometry": {"type": "Polygon", "coordinates": [ring]}})
GEOJSON.write_text(json.dumps({"type": "FeatureCollection", "features": features}))

print(f"Wrote {len(profile)} profiles, {len(df)} listings, {len(features)} polygons to data/raw/")
