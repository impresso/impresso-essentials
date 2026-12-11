"""Tests of the GitPython wrappers, using throwaway local repositories (no network)."""

import git
import pytest

from impresso_essentials.versioning.git_utils import (
    get_head_commit_url,
    is_git_repo,
    write_dump_to_fs,
)


@pytest.fixture
def repo(tmp_path):
    """A local git repo with one commit, to avoid depending on any git user config."""
    r = git.Repo.init(tmp_path / "repo")
    actor = git.Actor("Test", "test@example.com")
    (tmp_path / "repo" / "file.txt").write_text("hello")
    r.index.add(["file.txt"])
    r.index.commit("first commit", author=actor, committer=actor)
    return r


def test_is_git_repo(tmp_path, repo):
    assert is_git_repo(repo.working_tree_dir)
    # a directory that exists but is not a repo, and one that does not exist
    assert not is_git_repo(str(tmp_path))
    assert not is_git_repo(str(tmp_path / "does_not_exist"))


# NB: the ids are kept short on purpose: pytest builds the temp dir name from them, and
# `get_head_commit_url` treats any string containing "https" as a URL rather than a local path.
@pytest.mark.parametrize(
    "remote_url",
    [
        "git@github.com:impresso/some-repo.git",
        "https://github.com/impresso/some-repo.git",
    ],
    ids=["ssh", "web"],
)
def test_get_head_commit_url(repo, remote_url):
    repo.create_remote("origin", remote_url)
    expected = f"https://github.com/impresso/some-repo/commit/{repo.head.commit}"
    # works both with a repo object and with a local path
    assert get_head_commit_url(repo) == expected
    assert get_head_commit_url(repo.working_tree_dir) == expected


def test_write_dump_to_fs(tmp_path):
    out_dir = tmp_path / "new" / "dir"  # created if missing
    path = write_dump_to_fs('{"a": 1}', str(out_dir), "dump.json")
    assert path == str(out_dir / "dump.json")
    assert (out_dir / "dump.json").read_text() == '{"a": 1}'
