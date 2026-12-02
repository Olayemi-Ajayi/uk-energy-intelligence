import requests

url = (
    "https://api.neso.energy/api/3/action/"
    "datapackage_show"
)

params = {
    "id": "historic-demand-data"
}

response = requests.get(
    url,
    params=params,
    timeout=30
)

response.raise_for_status()

result = response.json()

if not result["success"]:
    raise RuntimeError("NESO API request failed")

resources = result["result"]["resources"]

for resource in resources:
    print(
        resource["name"],
        resource["id"],
        resource["format"],
        resource.get("url")
    )



for resource in resources:
    if resource["name"] == "historic_demand_data_2026":
        print("\nFULL RESOURCE METADATA:")
        print(resource)


for resource in resources:
    if resource["name"] == "historic_demand_data_2026":

        download_path = resource["path"]

        print("\nDOWNLOAD PATH:")
        print(download_path)

import pandas as pd
import requests
       

file_path = "https://api.neso.energy/dataset/8f2fe0af-871c-488d-8bad-960426f24601/resource/8a4a771c-3929-4e56-93ad-cdf13219dea5/download/demanddataupdate_2026.csv"
df = pd.read_csv(file_path)

print("--- 1. DATASET SHAPE (Rows, Columns) ---")
print(df.shape)

print("\n--- 2. COLUMN NAMES & DATA TYPES ---")
print(df.info())

print("\n--- 3. FIRST 5 ROWS ---")
print(df.head())

print("\n--- 4. MISSING VALUES COUNT ---")
print(df.isnull().sum())

print("\n--- 5. NUMERICAL SUMMARY STATISTICS ---")
print(df.describe())

