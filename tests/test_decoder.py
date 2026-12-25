from types import SimpleNamespace

import pandas as pd

from bssir.decoder import Decoder


def test_missing_codes_are_not_matched():
    decoder = object.__new__(Decoder)
    decoder.settings = SimpleNamespace(target="Code", year_col="Year")
    pairs = pd.DataFrame(
        {"Code": pd.array([5, pd.NA, 50], dtype="UInt32"), "Year": 1404}
    )
    row = pd.Series({"code_range": range(1, 10), "Year": 1404, "Label": "A"})

    table = decoder._build_year_code_table(pairs, row)

    assert table.index.tolist() == [(1404, 5)]
    assert table["Label"].tolist() == ["A"]
