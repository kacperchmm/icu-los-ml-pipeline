import argparse
import pandas as pd
import matplotlib.pyplot as plt

parser = argparse.ArgumentParser()
parser.add_argument("--patient_id", type=int, help="Patient SUBJECT_ID to visualize", default=200072)
args = parser.parse_args()

# Load data
df = pd.read_csv("./beam_output/aggregated_chartevents.csv", header=None,
                 names=["SUBJECT_ID", "HADM_ID", "ICUSTAY_ID", "ITEMID", "MEAN_VALUENUM"])

icu_id = args.patient_id
df_icu = df[df["ICUSTAY_ID"] == icu_id].reset_index(drop=True)

# Extract numeric item ID
df_icu["ITEMID_NUM"] = df_icu["ITEMID"].str.extract(r'(\d+)$').astype(float)

df_icu["hour"] = df_icu.index
df_icu["day"] = df_icu["hour"] / 24

plt.figure(figsize=(14, 6))
sc = plt.scatter(df_icu["day"], df_icu["MEAN_VALUENUM"],
                 c=df_icu["ITEMID_NUM"], cmap="Blues", alpha=0.75)

cb = plt.colorbar(sc)
cb.set_label("It")

plt.title(f"ICU {icu_id} – Simulated Multi-Day Chart")
plt.xlabel("Simulated ICU Day")
plt.ylabel("Mean Value")
plt.grid(True)
plt.tight_layout()
plt.show()
