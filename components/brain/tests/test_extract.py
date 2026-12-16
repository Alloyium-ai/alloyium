from brain_notepad.extract import extract_markdown_refs, normalize_slug, split_frontmatter


def test_normalize_slug_rejects_urls_and_normalizes_markdown_paths():
    assert normalize_slug("../people/Alice-Smith.md#bio") == "people/alice-smith"
    assert normalize_slug("https://example.com/people/alice") is None
    assert normalize_slug("not-a-page") is None


def test_extract_markdown_refs_skips_code_and_supports_wikilinks():
    body = """
    See [[people/alice|Alice]] and [Acme](companies/acme.md).

    `[[people/not-real]]`

    ```md
    [[companies/fake]]
    ```
    """
    refs = extract_markdown_refs(body, "default")
    assert {(r["source_id"], r["slug"]) for r in refs} == {
        ("default", "people/alice"),
        ("default", "companies/acme"),
    }


def test_split_frontmatter_parses_yaml_header():
    frontmatter, body = split_frontmatter("---\ntitle: Hello\ntype: note\n---\n# Body\n")
    assert frontmatter["title"] == "Hello"
    assert frontmatter["type"] == "note"
    assert body == "# Body\n"


def test_split_frontmatter_falls_back_when_yaml_title_has_unquoted_colon():
    frontmatter, body = split_frontmatter(
        "---\n"
        "title: Partner API import: $5 test + $1500\n"
        "tags: [platform, bridge]\n"
        "---\n"
        "# Body\n"
    )

    assert frontmatter["title"] == "Partner API import: $5 test + $1500"
    assert frontmatter["tags"] == "[platform, bridge]"
    assert body == "# Body\n"
