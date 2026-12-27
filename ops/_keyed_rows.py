"""Split the rows without a full join key off the two parquets ``ops/output_parity.sh`` compares.

ESPN lists some players with no ``athlete_id``. A null key matches nothing in a join, so the
comparison would report each such row twice, as "only in R" and "only in Python", and two in one
game would stop it as a duplicate key. The keyed rows go on to the comparison; the others are
compared here, as whole rows.

It also names the games that only one side has. The comparison counts their rows without saying which
games they are.

Usage: ``_keyed_rows.py R.parquet PY.parquet R_OUT.parquet PY_OUT.parquet KEY [KEY ...]``.
Exit 0 when both sides have the same such rows, 3 when not.
"""

from __future__ import annotations

import sys
from collections import Counter

import polars as pl

DIFFERENT = 3
#: how many game ids to print for a side before "and N more"
NAMED = 20


def split(df: pl.DataFrame, keys: list[str]) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The rows with every key, and the others."""
    blank = pl.any_horizontal(pl.col(keys).is_null())
    return df.filter(~blank), df.filter(blank)


def differences(r: pl.DataFrame, py: pl.DataFrame, keys: list[str]) -> list[str]:
    """What differs between the two sides' rows without a full key, on the columns both have in one type."""
    shared = [c for c in r.columns if c in keys or r.schema[c] == py.schema.get(c)]
    r_rows, py_rows = Counter(r.select(shared).rows()), Counter(py.select(shared).rows())
    at = [shared.index(k) for k in keys]
    out = []
    for side, extra in (("R", r_rows - py_rows), ("Python", py_rows - r_rows)):
        places = Counter()
        for row, n in extra.items():
            places[tuple(row[i] for i in at)] += n
        for place, n in sorted(places.items(), key=str):
            out.append(f"{n} only in {side} at {dict(zip(keys, place, strict=True))}")
    return out


def missing_games(r: pl.DataFrame, py: pl.DataFrame) -> list[str]:
    """The games one side has no row of, a line for each side that lacks some."""
    r_games, py_games = (set(df["game_id"].drop_nulls().cast(pl.Int64)) for df in (r, py))
    out = []
    for side, gone in (("R", py_games - r_games), ("Python", r_games - py_games)):
        if gone:
            named = ", ".join(str(g) for g in sorted(gone)[:NAMED])
            more = f" and {len(gone) - NAMED:,} more" if len(gone) > NAMED else ""
            out.append(f"{side} has no rows for {len(gone):,} game(s): {named}{more}")
    return out


def main(argv: list[str]) -> int:
    r_path, py_path, r_out, py_out, *keys = argv
    r, r_blank = split(pl.read_parquet(r_path), keys)
    py, py_blank = split(pl.read_parquet(py_path), keys)
    r.write_parquet(r_out)
    py.write_parquet(py_out)
    print(f"rows: R {r.height:,}, Python {py.height:,}")
    for line in missing_games(pl.concat([r, r_blank]), pl.concat([py, py_blank])):
        print(f"  {line}")
    if r_blank.is_empty() and py_blank.is_empty():
        return 0
    print(f"rows with a blank {' / '.join(keys)}: R {r_blank.height:,}, Python {py_blank.height:,}")
    found = differences(r_blank, py_blank, keys)
    for line in found:
        print(f"  ERROR {line}")
    return DIFFERENT if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
