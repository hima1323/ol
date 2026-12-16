"""Read a Delta table into pandas without Spark (delta-rs)."""
from deltalake import DeltaTable


def read_delta(path, columns=None):
    return DeltaTable(str(path)).to_pyarrow_dataset().to_table(columns=columns).to_pandas()
