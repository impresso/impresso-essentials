import nltk
import pytest

from impresso_essentials.text_utils import (
    WHITESPACE_RULES,
    is_stopword_or_all_stopwords,
    normalize_text,
    segment_and_trim_sentences,
    tokenise,
)


@pytest.mark.parametrize(
    "text,language,expected",
    [
        # Empty string
        ("", "en", []),
        # Single word, no punctuation
        ("hello", "en", ["hello"]),
        # NB: literal spaces are kept as their own tokens (they are part of the whitespace
        # rules, used to rebuild text), while "\n" and "\t" are dropped.
        # Sentence with punctuation (English falls back to the "other" rules)
        ("Hello, world!", "en", ["Hello", ",", " ", "world", "!"]),
        # French rules: "!" is not split from the word (French puts a space before it)
        ("Bonjour, le monde!", "fr", ["Bonjour", ",", " ", "le", " ", "monde!"]),
        # French quotes are not part of the rules, so they stay attached to the word
        ("«Bonjour le monde»", "fr", ["«Bonjour", " ", "le", " ", "monde»"]),
        # Parentheses and brackets
        ("(Hello) [world]!", "en", ["(", "Hello", ")", " ", "[", "world", "]", "!"]),
        # Language without specific rules falls back to "other"
        ("Hello world!", "es", ["Hello", " ", "world", "!"]),
        # Each space is its own token
        ("Hello   world", "en", ["Hello", " ", " ", " ", "world"]),
        # Newline and tab characters are dropped
        ("Hello\nworld\t!", "en", ["Hello", "world", "!"]),
        # French apostrophe and hyphen are separate tokens
        ("l'homme-loup", "fr", ["l", "'", "homme", "-", "loup"]),
    ],
)
def test_tokenise(text, language, expected):
    assert tokenise(text, language) == expected


def test_whitespace_rules_keys():
    """Ensure that the necessary keys exist in WHITESPACE_RULES."""
    for language, rules in WHITESPACE_RULES.items():
        assert (
            "pct_no_ws_before_after" in rules
        ), f"Missing key 'pct_no_ws_before_after' for {language}"
        assert (
            "pct_no_ws_before" in rules
        ), f"Missing key 'pct_no_ws_before' for {language}"
        assert (
            "pct_no_ws_after" in rules
        ), f"Missing key 'pct_no_ws_after' for {language}"


def test_segment_and_trim_sentences():
    text = "This is the first sentence. This is the second one."
    assert segment_and_trim_sentences(text, "en", 100) == [
        "This is the first sentence. ",
        "This is the second one.",
    ]


def test_segment_and_trim_sentences_max_length():
    # a sentence longer than max_length is cut at spaces: no piece exceeds the limit
    # and no words are lost
    text = "one two three four five six"
    sentences = segment_and_trim_sentences(text, "en", 10)
    assert len(sentences) > 1
    assert all(len(s) <= 10 for s in sentences)
    assert " ".join(sentences).split() == text.split()


def test_segment_and_trim_sentences_unknown_language_falls_back_to_english():
    assert segment_and_trim_sentences("Hello there. Bye.", "xx", 100) == ["Hello there. ", "Bye."]


def test_is_stopword_or_all_stopwords():
    # needs NLTK data: `python -m nltk.downloader stopwords punkt_tab`
    try:
        nltk.data.find("corpora/stopwords")
        nltk.data.find("tokenizers/punkt_tab")
    except LookupError:
        pytest.skip("NLTK stopwords / punkt_tab data not downloaded")
    assert is_stopword_or_all_stopwords("the", ["english"])
    assert not is_stopword_or_all_stopwords("newspaper", ["english"])


def test_normalize_text():
    # spaces and tabs are removed, newlines are kept
    assert normalize_text("a b\tc\nd  e") == "abc\nde"
