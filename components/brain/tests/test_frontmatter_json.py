from brain_notepad.store import BrainStore


def test_yaml_date_frontmatter_is_json_safe(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")

    result = store.upsert_page(
        slug="specs/date-frontmatter",
        type="spec",
        body="---\nupdated: 2026-05-26\n---\n# Date Frontmatter\n",
    )

    assert result.page.frontmatter["updated"] == "2026-05-26"
