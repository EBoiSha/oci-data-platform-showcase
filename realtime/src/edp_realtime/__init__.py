"""Window reconciliation (snapshot diff) of EDP source tables for near-real-time loads into the DWH.

Per table and cycle: Phase A reads key + row hash over a window on the source, the diff against the last
snapshot finds new and changed keys, Phase B reads the full rows of those keys only. Changes are written
as Parquet next to the new snapshot. Deletes are out of scope: a key missing at the source is ignored.
"""

__version__ = "0.1.0"
