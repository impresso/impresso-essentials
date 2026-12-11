"""Small tests for the canonical and rebuilt counting in versioning/aggregators.py."""

import dask.bag as db
import pytest

from impresso_essentials.versioning.aggregators import (
    compute_stats_in_canonical_bag,
    counts_for_canonical_issue,
    counts_for_rebuilt,
)


def _issue(issue_id, pages, item_types, **extra):
    """Build a minimal canonical issue: pp = page ids, i = content items."""
    return {
        "id": issue_id,
        "pp": pages,
        "i": [{"m": {"tp": tp}} for tp in item_types],
        **extra,
    }


def test_counts_for_canonical_issue_paper():
    # Pages are counted as unique ids, images only as items of type "image".
    issue = _issue("abc-1900-01-01-a", ["p1", "p1", "p2"], ["ar", "image", "image"])
    assert counts_for_canonical_issue(issue, incl_alias_yr=True) == {
        "media_alias": "abc",
        "year": "1900",
        "issues": 1,
        "content_items_out": 3,
        "pages": 2,
        "images": 2,
    }


def test_counts_for_canonical_issue_audio_and_mismatch():
    # Audio issues count unique recordings ("rr") instead of pages and images.
    audio = _issue("rad-1950-01-01-a", [], ["ar"], sm="audio", rr=["r1", "r1", "r2"])
    assert counts_for_canonical_issue(audio, src_medium="audio") == {
        "issues": 1,
        "content_items_out": 1,
        "audios": 2,
    }
    # A source medium that differs from the one given must raise, not pass silently.
    with pytest.raises(AttributeError):
        counts_for_canonical_issue(_issue("abc-1900-01-01-a", ["p1"], [], sm="audio"))


def test_counts_for_rebuilt_content_item():
    # The issue id is the ci id without its last segment; tokens split on whitespace.
    ci = {"id": "abc-1900-01-01-a-i0003", "ft": "one two  three"}
    assert counts_for_rebuilt(ci, include_alias=True) == {
        "media_alias": "abc",
        "year": "1900",
        "issues": "abc-1900-01-01-a",
        "content_items_out": 1,
        "ft_tokens": 3,
    }
    # Without full text there are zero tokens, and passim output has no token count.
    assert counts_for_rebuilt({"ci_id": "abc-1900-01-01-a-i0001"})["ft_tokens"] == 0
    assert "ft_tokens" not in counts_for_rebuilt(ci, passim=True)


def test_compute_stats_in_canonical_bag_groups_by_title_and_year():
    # Issues are summed per (title, year), over several partitions.
    issues = [
        _issue("abc-1900-01-01-a", ["p1", "p2"], ["ar", "image"]),
        _issue("abc-1900-01-02-a", ["p1"], ["ar", "ar", "image"]),
        _issue("abc-1901-01-01-a", ["p1"], ["ar"]),
        _issue("xyz-1900-01-01-a", ["p1", "p2", "p3"], ["image"]),
    ]
    bag = db.from_sequence(issues, npartitions=3)
    result = compute_stats_in_canonical_bag(bag, title="test")
    rows = {(r["media_alias"], r["year"]): r for r in result}

    assert len(rows) == 3
    assert rows[("abc", "1900")] == {
        "media_alias": "abc", "year": "1900",
        "issues": 2, "content_items_out": 5, "pages": 3, "images": 2,
    }
    assert rows[("abc", "1901")]["images"] == 0
    assert rows[("xyz", "1900")]["pages"] == 3
