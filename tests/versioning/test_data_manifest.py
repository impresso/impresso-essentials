"""Tests of the parts of DataManifest which do not need S3 (version rules, counts)."""

import pytest

from impresso_essentials.versioning.data_manifest import DataManifest


@pytest.fixture
def repo_with_remote(repo):
    repo.create_remote("origin", "git@github.com:impresso/some-repo.git")
    return repo


@pytest.fixture
def manifest(repo_with_remote, tmp_path):
    return DataManifest(
        data_stage="canonical",
        s3_output_bucket="s3://11-canonical-staging/partition",
        git_repo=repo_with_remote,
        temp_dir=str(tmp_path / "tmp"),
    )


def test_init_splits_bucket_and_partition(manifest):
    assert manifest.output_bucket_name == "11-canonical-staging"
    assert manifest.output_s3_partition == "partition"
    assert manifest.commit_url.startswith("https://github.com/impresso/some-repo/commit/")


def test_init_invalid_version_is_ignored(repo_with_remote, tmp_path):
    kwargs = dict(
        data_stage="canonical",
        s3_output_bucket="b",
        git_repo=repo_with_remote,
        temp_dir=str(tmp_path),
    )
    assert DataManifest(new_version="v1-2-3", **kwargs).version == "v1.2.3"
    # an invalid version is dropped, so that it can be inferred later
    assert DataManifest(new_version="1.2", **kwargs).version is None


def test_manifest_filename(manifest):
    assert manifest._manifest_filename == ""  # not available before the version is
    manifest.version = "v1.2.3"
    assert manifest._manifest_filename == "canonical_v1-2-3.json"


@pytest.mark.parametrize(
    "attrs,addition,expected",
    [
        # no previous version: always the first one
        ({"prev_version": None}, True, "v0.0.1"),
        # new data: major increase, even for a patch
        ({"prev_version": "v1.2.3"}, True, "v2.0.0"),
        ({"prev_version": "v1.2.3", "is_patch": True}, True, "v2.0.0"),
        # patch, or only counting without modified info: patch increase
        ({"prev_version": "v1.2.3", "is_patch": True}, False, "v1.2.4"),
        ({"prev_version": "v1.2.3", "only_counting": True}, False, "v1.2.4"),
        # modified info or re-ingestion: minor increase
        ({"prev_version": "v1.2.3", "only_counting": True, "modified_info": True}, False, "v1.3.0"),
        ({"prev_version": "v1.2.3"}, False, "v1.3.0"),
    ],
)
def test_get_current_version(manifest, attrs, addition, expected):
    for k, v in attrs.items():
        setattr(manifest, k, v)
    assert manifest._get_current_version(addition=addition) == expected


def test_add_by_title_year_counts(manifest):
    # print media have no "audios" count
    counts = {"content_items_out": 1, "issues": 1, "pages": 1, "images": 1}
    assert not manifest.has_title_year_key("GDL", "1900")

    assert manifest.add_by_title_year("GDL", "1900", counts, src_medium="print")
    assert manifest.has_title_year_key("GDL", "1900")
    assert not manifest.has_title_year_key("GDL", "1901")

    # adding the same title-year again accumulates, and ids give the same title and year
    assert manifest.add_by_ci_id("GDL-1900-01-01-a-i0001", counts, src_medium="print")
    stats = manifest._processing_stats["GDL"]["1900"]
    assert all(stats.counts[k] == 2 for k in counts)
