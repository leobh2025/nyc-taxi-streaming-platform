import pandas as pd

df = pd.read_csv(
    "data/raw/train.csv",
    nrows=100000
)

df.to_csv(
    "data/raw/train_sample.csv",
    index=False
)

print("sample criado")
