import dask
import dask.bag as db
import pytest

from impresso_essentials.utils import DataStage
from impresso_essentials.versioning.compute_manifest import compute_stats_for_stage
from impresso_essentials.versioning.data_statistics import MediaStatistics


def test_textqalm_manifest_scores_and_coverage():
    records = [
        {"id": "j_midi-1971-05-15-a-i0001", "qa_score": 0.578},
        {"id": "j_midi-1971-07-02-a-i0001", "qa_score": 0.719},
        {"id": "j_midi-1972-05-15-a-i0001", "qa_score": 0},
        {"id": "j_midi-1972-05-15-a-i0002", "qa_score": None},
        {"id": "j_midi-1973-05-15-a-i0001", "qa_score": None},
    ]
    with dask.config.set(scheduler="synchronous"):
        rows = compute_stats_for_stage(db.from_sequence(records, npartitions=5), DataStage.TEXTQALM)

    title = MediaStatistics("textqalm", "title", "j_midi")
    for row, (year, issues, scored, skipped, mean) in zip(
        rows,
        [
            ("1971", 2, 2, 0, pytest.approx(0.6485)),
            ("1972", 1, 1, 1, 0),
            ("1973", 1, 0, 1, None),
        ],
        strict=True,
    ):
        assert row.pop("year") == year
        assert row.pop("media_alias") == "j_midi"
        stats = MediaStatistics("textqalm", "year", year, counts=row)
        assert stats.pretty_print()["media_stats"] == {
            "issues": issues,
            "content_items_out": scored + skipped,
            "scored_items": scored,
            "skipped_items": skipped,
            "avg_qa_score": mean,
        }
        assert title.add_counts(row)
    assert title.pretty_print()["media_stats"]["avg_qa_score"] == pytest.approx(1.297 / 3)
