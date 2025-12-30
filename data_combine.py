import pandas as pd
import os

input_folder = "./NSE_Stocks_Data/"
output_file = "all_companies_stock_data_combined.csv"

first_file = True
total=len(os.listdir(input_folder))
i=1

for file in os.listdir(input_folder):
    if file.endswith(".csv"):
        print(f"Handling {file} {i}/{total}")
        company_name = file.replace(".csv", "")
        i+=1
        # Read in chunks
        for chunk in pd.read_csv(os.path.join(input_folder, file), chunksize=200000):
            chunk['company_name'] = company_name

            # Write header only once
            chunk.to_csv(output_file, mode='a', header=first_file, index=False)
            first_file = False

print("Done!")
