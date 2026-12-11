import pytest

from impresso_essentials.versioning.helpers import (
    extract_version,
    increment_version,
    validate_version,
    version_as_list,
)


@pytest.mark.parametrize(
    "version,expected",
    [
        ("v1.2.3", "v1.2.3"),
        # hyphens are accepted by mistake and converted to dots
        ("v1-2-3", "v1.2.3"),
        ("v10.0.25", "v10.0.25"),
        # missing "v", missing patch, or extra parts are invalid
        ("1.2.3", None),
        ("v1.2", None),
        ("v1.2.3.4", None),
    ],
)
def test_validate_version(version, expected):
    assert validate_version(version) == expected


def test_version_as_list():
    assert version_as_list("v1.2.3") == ["1", "2", "3"]
    assert version_as_list("1-2-3") == ["1", "2", "3"]


@pytest.mark.parametrize(
    "path,expected",
    [
        ("canonical_v1-2-3.json", "v1.2.3"),
        ("s3://bucket/manifests/rebuilt_v0-10-1.json", "v0.10.1"),
    ],
)
def test_extract_version(path, expected):
    assert extract_version(path) == expected


def test_extract_version_as_int():
    # each part gets 2 digits: v1.2.3 -> 1 02 03
    assert extract_version("canonical_v1-2-3.json", as_int=True) == 10203
    # numeric order is preserved, which is what the as_int option is for
    assert extract_version("x_v1-10-0.json", as_int=True) > extract_version(
        "x_v1-9-9.json", as_int=True
    )


@pytest.mark.parametrize(
    "increment,expected",
    [("major", "v2.0.0"), ("minor", "v1.3.0"), ("patch", "v1.2.4")],
)
def test_increment_version(increment, expected):
    # major and minor reset all the following numbers to 0
    assert increment_version("v1.2.3", increment) == expected


def test_increment_version_invalid_increment():
    with pytest.raises(ValueError):
        increment_version("v1.2.3", "huge")
