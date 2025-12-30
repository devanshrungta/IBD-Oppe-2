import pandas as pd
import numpy as np
import os
import glob
import heapq

# ==========================================================
# CONFIG
# ==========================================================
INPUT_FILE = "all_companies_stock_data_combined.csv"
TMP_DIR = "tmp_cleaned_chunks"
FINAL_PARQUET = "cleaned_stock_data.parquet"
FINAL_CSV = "cleaned_stock_data.csv"
CHUNK_SIZE = 200_000

NUMERIC_COLS = ["open", "high", "low", "close", "volume"]

# ==========================================================
# STEP 0: PREP
# ==========================================================

os.makedirs(TMP_DIR, exist_ok=True)
print("\n==============================================")
print("Starting preprocessing pipeline...")
print("==============================================\n")

# ==========================================================
# STEP 1 — PASS 1: Missing Value Summary (Streaming)
# ==========================================================

print("STEP 1: Computing missing value summary (streaming)...")

total_rows = 0
missing_counts = None

for chunk in pd.read_csv(INPUT_FILE, chunksize=CHUNK_SIZE, low_memory=False):
    total_rows += len(chunk)
    if missing_counts is None:
        missing_counts = chunk.isnull().sum()
    else:
        missing_counts += chunk.isnull().sum()

missing_percent = (missing_counts / total_rows) * 100

summary_df = pd.DataFrame({
    "missing_count": missing_counts,
    "missing_percent": missing_percent
}).sort_values("missing_percent", ascending=False)

print("\nMissing Value Summary:")
print(summary_df)
print(f"\nTotal rows in raw dataset: {total_rows}\n")
print("STEP 1 COMPLETE\n")

rows_original = total_rows

# ==========================================================
# STEP 2 — PASS 2: Clean Chunks & Save Parquet Files
# ==========================================================

print("STEP 2: Cleaning data in chunks and writing temporary parquet files...\n")

chunk_id = 0
rows_before_chunks = 0
rows_after_cleaning_chunks = 0

for chunk in pd.read_csv(INPUT_FILE, chunksize=CHUNK_SIZE, low_memory=False):

    print(f"Processing chunk {chunk_id}...")

    rows_before_chunks += len(chunk)

    # Convert numeric columns (fix dtype warnings)
    for col in NUMERIC_COLS:
        chunk[col] = pd.to_numeric(chunk[col], errors="coerce")

    # Drop rows with NA in numeric columns or timestamp
    chunk = chunk.dropna(subset=NUMERIC_COLS + ["timestamp"])

    # Convert timestamp
    chunk["timestamp"] = pd.to_datetime(chunk["timestamp"], errors="coerce")
    chunk = chunk.dropna(subset=["timestamp"])

    rows_after_cleaning_chunks += len(chunk)

    # Sort chunk before writing
    chunk = chunk.sort_values("timestamp")

    out_path = f"{TMP_DIR}/chunk_{chunk_id}.parquet"
    chunk.to_parquet(out_path)
    print(f"→ Chunk {chunk_id} cleaned and saved to {out_path} ({len(chunk)}/{rows_before_chunks} rows retained)")

    chunk_id += 1

print(f"\nRows retained after cleaning all chunks: {rows_after_cleaning_chunks}/{rows_before_chunks} "
      f"({rows_after_cleaning_chunks / rows_before_chunks * 100:.2f}%)")
print(f"Percentage of original data retained: {rows_after_cleaning_chunks / rows_original * 100:.2f}%")
print("STEP 2 COMPLETE\n")

# ==========================================================
# STEP 3 — External Merge Sort (Memory-Safe)
# ==========================================================
TMP_DIR = "tmp_cleaned_chunks"
FINAL_CSV = "cleaned_stock_data.csv"

print("\nSTEP 3: Merging and sorting all parquet chunks...\n")

# Find all parquet chunks
chunk_files = sorted(glob.glob(f"{TMP_DIR}/*.parquet"))
print(f"Found {len(chunk_files)} chunks.\n")

# Read and merge all chunks
all_dfs = []
total_rows = 0
for i, file in enumerate(chunk_files):
    print(f"Reading chunk {i+1}/{len(chunk_files)}: {file}")
    df = pd.read_parquet(file)
    all_dfs.append(df)
    total_rows += len(df)
    print(f"Chunk {i+1} done. Rows so far: {total_rows}")

# Concatenate all chunks
print("\nConcatenating all chunks...")
merged_df = pd.concat(all_dfs, ignore_index=True)
print(f"Total rows after concatenation: {len(merged_df)}")

# Sort by timestamp
print("Sorting merged data by timestamp...")
merged_df = merged_df.sort_values("timestamp")

# Save to final CSV
print(f"Saving sorted data to {FINAL_CSV} ...")
merged_df.to_csv(FINAL_CSV, index=False)

print("\nSTEP 3 COMPLETE")
print(f"Final CSV saved: {FINAL_CSV}")
print(f"Total rows: {len(merged_df)}")
# ==========================================================
# DONE
# ==========================================================
