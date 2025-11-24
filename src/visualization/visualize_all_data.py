import os
import argparse
import pandas as pd
import matplotlib.pyplot as plt
import glob
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
import numpy as np

# --- Parse CLI args ---
parser = argparse.ArgumentParser()
parser.add_argument("--output_dir", type=str, default="./output/test_predictions")
parser.add_argument("--upper_filter", type=int, default=None)
parser.add_argument("--lower_filter", type=int, default=None)
args = parser.parse_args()

# --- Paths ---
visualization_csv_dir = os.path.join(args.output_dir, "visualization_data")

# Load the prediction results
df = pd.read_csv(args.output_dir)  # Adjust filename as needed

if args.upper_filter is not None:
  df = df[df['LOS'] <= args.upper_filter]

if args.lower_filter is not None:
  df = df[df['LOS'] >= args.lower_filter]

rmse = np.sqrt(mean_squared_error(df['LOS'], df['prediction_LOS']))
mae = mean_absolute_error(df['LOS'], df['prediction_LOS'])
r2 = r2_score(df['LOS'], df['prediction_LOS'])

print(f"RMSE: {rmse:.2f}, MAE: {mae:.2f}, R²: {r2:.2f}")

# Scatter plot
plt.figure(figsize=(8, 6))
plt.scatter(df['LOS'], df['prediction_LOS'], alpha=0.3)
plt.xlabel("Actual LOS (days)")
plt.ylabel("Predicted LOS (days)")
plt.title("Predicted vs Actual LOS")
plt.plot([0, df['LOS'].max()], [0, df['LOS'].max()], 'r--')  # Identity line
plt.grid(True)
plt.show()
