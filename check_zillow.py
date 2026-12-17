import pandas as pd
z = pd.read_csv("data/raw/zhvi.csv")
dates = [c for c in z.columns if c[:2] == "20"]
r = z[(z.RegionName == "Story County") & (z.StateName == "IA")]
print("rows in file:", len(z), "| Story County rows found:", len(r))
if len(r):
    v = r.iloc[0][dates].dropna()
    print("first month:", v.index[0], "| last month:", v.index[-1], "| months:", len(v))
