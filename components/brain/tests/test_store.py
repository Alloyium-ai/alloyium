from brain_notepad.store import BrainStore


def test_upsert_reconciles_wikilink_graph(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="people/alice", title="Alice", type="person", body="# Alice")
    store.upsert_page(slug="companies/acme", title="Acme", type="company", body="# Acme")

    result = store.upsert_page(
        slug="meetings/standup",
        title="Standup",
        type="meeting",
        body="# Standup\n\nDiscussed [[people/alice]] and [Acme](companies/acme.md).",
    )

    assert result.links_created == 2
    links = store.list_links("default", "meetings/standup")
    assert {(link.to_slug, link.link_type) for link in links} == {
        ("people/alice", "mentions"),
        ("companies/acme", "mentions"),
    }

    graph = store.traverse_graph("default", "meetings/standup", depth=1)
    assert {edge.to_slug for edge in graph} == {"people/alice", "companies/acme"}


def test_frontmatter_incoming_relationships(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="people/alice", title="Alice", type="person", body="# Alice")
    store.upsert_page(
        slug="companies/acme",
        title="Acme",
        type="company",
        body="---\nkey_people:\n  - Alice\n---\n# Acme\n",
    )

    backlinks = store.list_links("default", "companies/acme", incoming=True)
    assert [(link.from_slug, link.link_type, link.link_source) for link in backlinks] == [
        ("people/alice", "works_at", "frontmatter")
    ]


def test_reconcile_removes_stale_derived_links(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="people/alice", title="Alice", type="person", body="# Alice")
    store.upsert_page(slug="people/bob", title="Bob", type="person", body="# Bob")
    store.upsert_page(slug="notes/test", title="Test", type="note", body="[[people/alice]] [[people/bob]]")
    store.upsert_page(slug="notes/test", title="Test", type="note", body="[[people/alice]]")

    links = store.list_links("default", "notes/test")
    assert [link.to_slug for link in links] == ["people/alice"]


def test_search_returns_pages(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="notes/vector-search", title="Vector Search", type="note", body="hybrid retrieval graph memory")

    results = store.search("hybrid retrieval", source_id="default")
    assert results
    assert results[0].slug == "notes/vector-search"
    assert results[0].created_at
    assert results[0].updated_at


def test_list_pages_can_filter_and_sort_by_entry_time(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="briefs/old", title="Old Brief", type="brief", body="# Old Brief")
    store.upsert_page(slug="briefs/new", title="New Brief", type="brief", body="# New Brief")
    store.upsert_page(slug="notes/other", title="Other", type="note", body="# Other")
    with store.conn:
        store.conn.execute(
            "UPDATE pages SET created_at = ?, updated_at = ? WHERE slug = ?",
            ("2026-05-01T10:00:00Z", "2026-05-01T10:00:00Z", "briefs/old"),
        )
        store.conn.execute(
            "UPDATE pages SET created_at = ?, updated_at = ? WHERE slug = ?",
            ("2026-05-02T10:00:00Z", "2026-05-02T10:00:00Z", "briefs/new"),
        )
        store.conn.execute(
            "UPDATE pages SET created_at = ?, updated_at = ? WHERE slug = ?",
            ("2026-05-03T10:00:00Z", "2026-05-03T10:00:00Z", "notes/other"),
        )

    results = store.list_pages(source_id="default", page_type="brief", sort_by="created_at", order="asc")

    assert [page.slug for page in results] == ["briefs/old", "briefs/new"]


def test_upsert_persists_raw_markdown_file_and_syncs_disk_edits(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    store.upsert_page(slug="notes/raw-file", title="Raw File", type="note", body="# Raw File\n\nOriginal")

    path = tmp_path / "md" / "default" / "notes" / "raw-file.md"
    assert path.read_text(encoding="utf-8") == "# Raw File\n\nOriginal"

    path.write_text("# Raw File\n\nEdited on disk", encoding="utf-8")
    result = store.sync_source_from_disk("default")

    assert result["indexed"] == 1
    assert store.get_page("default", "notes/raw-file").body == "# Raw File\n\nEdited on disk"


def test_semantic_search_uses_embedding_index(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="notes/memory-retrieval", title="Memory Retrieval", type="note", body="embedding retrieval memory graph")

    results = store.semantic_search("memory retrieval", source_id="default")

    assert results
    assert results[0].slug == "notes/memory-retrieval"
