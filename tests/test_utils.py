import json
from contextlib import ExitStack
from datetime import date

import jsonschema
import pytest

from impresso_essentials.utils import (
    DataStage,
    IssueDir,
    compose_batches,
    compose_batches_per_title,
    get_pkg_resource,
    get_provider_for_alias,
    validate_against_schema,
    validate_granularity,
    validate_stage,
)

KEYS = {"a": 1.2, "b": 0.8, "c": 2.1, "d": 0.5}


def test_compose_batches_empty_input():
    assert compose_batches({}, 2.0) == []
    assert compose_batches({}, 2, criteria="count") == []


def test_compose_batches_size():
    assert compose_batches(KEYS, 2.0) == [(2.0, ["a", "b"]), (2.1, ["c"]), (0.5, ["d"])]


def test_compose_batches_size_all_below_threshold():
    assert compose_batches(KEYS, 100) == [(pytest.approx(4.6), ["a", "b", "c", "d"])]


def test_compose_batches_single_oversize_file():
    # an oversize file gets its own batch, with no empty batch emitted before it
    assert compose_batches({"big": 9.0, "x": 1.0}, 2.0) == [(9.0, ["big"]), (1.0, ["x"])]
    assert compose_batches({"x": 1.0, "big": 9.0}, 2.0) == [(1.0, ["x"]), (9.0, ["big"])]
    assert compose_batches({"big": 9.0}, 2.0) == [(9.0, ["big"])]


def test_compose_batches_count():
    assert compose_batches(KEYS, 2, criteria="count") == [(2, ["a", "b"]), (2, ["c", "d"])]
    assert compose_batches(KEYS, 3, criteria="count") == [(3, ["a", "b", "c"]), (1, ["d"])]


@pytest.mark.parametrize("threshold", [0, -1])
@pytest.mark.parametrize("criteria", ["size", "count"])
def test_compose_batches_non_positive_threshold(threshold, criteria):
    with pytest.raises(ValueError, match="threshold"):
        compose_batches(KEYS, threshold, criteria=criteria)


@pytest.mark.parametrize("criteria", ["weight", "", "SIZE", None])
def test_compose_batches_invalid_criteria(criteria):
    with pytest.raises(ValueError, match="criteria"):
        compose_batches(KEYS, 2.0, criteria=criteria)


def test_compose_batches_per_title_all_titles():
    data = {"t1": KEYS, "t2": {"z": 1.0}}
    assert compose_batches_per_title(data, 3.0) == {
        "t1": compose_batches(KEYS, 3.0),
        "t2": [(1.0, ["z"])],
    }


def test_compose_batches_per_title_titles_filter():
    data = {"t1": KEYS, "t2": {"z": 1.0}}
    assert compose_batches_per_title(data, 3.0, titles=["t2"]) == {"t2": [(1.0, ["z"])]}


def test_compose_batches_per_title_unknown_title():
    with pytest.raises(KeyError):
        compose_batches_per_title({"t1": KEYS}, 3.0, titles=["missing"])


def test_compose_batches_per_title_forwards_criteria():
    data = {"t1": KEYS}
    assert compose_batches_per_title(data, 2, criteria="count") == {
        "t1": [(2, ["a", "b"]), (2, ["c", "d"])]
    }


# ---- IssueDir, validators and schema validation ----

def test_issue_dir_fields():
    issue = IssueDir("SNL", "DLE", date(1910, 1, 1), "a", "s3://bucket/path")
    assert issue.provider == "SNL" and issue.alias == "DLE"
    assert issue.date == date(1910, 1, 1) and issue.edition == "a"
    # all fields are required (provider was added at some point)
    with pytest.raises(TypeError):
        IssueDir("DLE", date(1910, 1, 1), "a", "path")


def test_validate_stage():
    # accepts the enum key or its value, and can return the value as str
    assert validate_stage("canonical") == DataStage.CANONICAL
    assert validate_stage("CANONICAL", return_value_str=True) == "canonical"
    with pytest.raises((KeyError, ValueError)):
        validate_stage("not-a-stage")


def test_validate_granularity():
    assert validate_granularity("YEAR") == "year"
    with pytest.raises(ValueError):
        validate_granularity("decade")


def test_get_provider_for_alias():
    assert get_provider_for_alias("DLE") == "SNL"
    with pytest.raises(ValueError):
        get_provider_for_alias("NOT_A_MEDIA_ALIAS")


def _sample_manifest():
    file_mng = ExitStack()
    path = get_pkg_resource(file_mng, "data/outputs/manifests/canonical_v4-5-0.json")
    with open(path, encoding="utf-8") as f:
        manifest = json.load(f)
    file_mng.close()
    return manifest


def test_validate_against_schema_valid_manifest():
    # the manifest shipped with the package must satisfy the manifest schema
    validate_against_schema(_sample_manifest())


def test_validate_against_schema_invalid_manifest():
    manifest = _sample_manifest()
    manifest.pop("mft_version")
    with pytest.raises(jsonschema.ValidationError):
        validate_against_schema(manifest)
