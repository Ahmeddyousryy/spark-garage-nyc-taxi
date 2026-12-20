import pandas as pd

df = pd.read_csv("tests/benchmark.csv")

# Convert CPU percentages
df["CPU_Percent"] = (
    df["CPU_Percent"].str.replace("%", "").astype(float)
)

# Extract memory usage in MiB
df["Memory_Used_MiB"] = (
    df["Memory_Usage"]
    .str.extract(r"([\d.]+)\s*(MiB|GiB)")
    .apply(
        lambda row: float(row[0]) *
        (1024 if row[1] == "GiB" else 1),
        axis=1
    )
)

# Calculate container statistics
summary = df.groupby("Container").agg(
    Average_CPU=("CPU_Percent", "mean"),
    Peak_CPU=("CPU_Percent", "max"),
    Average_Memory_MiB=("Memory_Used_MiB", "mean"),
    Peak_Memory_MiB=("Memory_Used_MiB", "max")
)

print(summary.round(2))