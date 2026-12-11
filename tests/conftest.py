import git
import pytest


@pytest.fixture
def repo(tmp_path):
    """A local git repo with one commit, to avoid depending on any git user config."""
    r = git.Repo.init(tmp_path / "repo")
    actor = git.Actor("Test", "test@example.com")
    (tmp_path / "repo" / "file.txt").write_text("hello")
    r.index.add(["file.txt"])
    r.index.commit("first commit", author=actor, committer=actor)
    return r
