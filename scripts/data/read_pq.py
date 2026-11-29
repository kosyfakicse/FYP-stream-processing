import pyarrow.parquet as pq
import pandas as pd

path = r"C:\Users\chuic\vscode\project\FYP-stream-processing\data\raw\yellow_tripdata_2026-06.parquet"
trips = pq.read_table(path).to_pandas()


print(trips.sample(10).to_string())              # 10 random rows
print(trips.sample(10, random_state=42).to_string())  # same 10 rows every run
print(trips.sample(frac=0.001, random_state=42))      # 0.1% of rows (~3.8k)


trips.info()                    # column types + non-null counts
trips.describe()                # min/max/mean per numeric column
print(trips["payment_type"].value_counts())   # quick distribution
