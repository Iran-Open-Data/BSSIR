from pathlib import Path

import pytest
import yaml

import bssir

PATH = Path(bssir.__file__).parent / "metadata" / "occupations.yaml"
METADATA = yaml.safe_load(PATH.read_text(encoding="utf-8"))


@pytest.mark.parametrize("name", ["isco_88", "isco_08"])
def test_ranges_are_not_reversed(name):
    reversed_ranges = [
        key
        for key, item in METADATA[name]["items"].items()
        if isinstance(item["code"], dict)
        and item["code"]["start"] >= item["code"]["end"]
    ]
    assert not reversed_ranges


@pytest.mark.parametrize("name", ["isco_88", "isco_08"])
def test_major_groups_cover_all_codes(name):
    ranges = sorted(
        (item["code"]["start"], item["code"]["end"])
        for item in METADATA[name]["items"].values()
        if item["level"] == 1
    )
    assert ranges == [(i * 1000, (i + 1) * 1000) for i in range(10)]
