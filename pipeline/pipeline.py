import sys

import pandas as pd

month = int(sys.argv[1])


print("arguments", sys.argv)

df = pd.DataFrame({"day":[1,2], "num_passengers":[3,4]})
df['month'] = month
print(df.head())


df.to_parquet(f"output_month_{month}.parquet")
# print(f"job finished successfully for month = {month}")


print(f"Running pipeline, month={month}")