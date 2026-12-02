import pytest

from impresso_essentials.utils import compose_batches, compose_batches_per_title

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
