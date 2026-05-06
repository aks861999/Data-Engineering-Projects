from ucimlrepo import fetch_ucirepo
import pandas as pd

d = fetch_ucirepo(id=601)
df = d.data.features.join(d.data.targets)
# Rename columns to remove special characters for Spark compatibility
df.columns = [
    c.replace(" ", "_").replace("[", "").replace("]", "").replace("/", "_per_")
    for c in df.columns
]
df.to_csv("data/ai4i2020.csv", index=False)
print(f"Saved {len(df)} rows, columns: {list(df.columns)}")