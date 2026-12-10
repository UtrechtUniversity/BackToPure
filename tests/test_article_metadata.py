from collections import defaultdict

import pytest

from openalex_utils import transform_openalex_to_df
from pure_researchoutputs import construct_research_output_json


def proposal(**extra):
    work = dict(title="Example", doi="https://doi.org/10.1234/example", type="article",
                publication_date="2025-03-04", keywords=[], authorships=[
                    {"author": {"id": "A1", "display_name": "Test Author"}}])
    work.update(extra)
    df, errors = transform_openalex_to_df({"results": [work]})
    assert errors.empty
    row = df.iloc[0].to_dict()
    row.update(parsed_contributors=[], parsed_organizations=[], managing_org="org", journal="j")
    return construct_research_output_json(row), row


def word_positions(text):
    index = defaultdict(list)
    for position, word in enumerate(text.split()):
        index[word].append(position)
    return dict(reversed(list(index.items())))


def location(is_open):
    return {"landing_page_url": "https://doi.org/10.1234/EXAMPLE", "is_oa": is_open,
            "source": {"type": "journal"}, "version": "publishedVersion"}


def test_complete_article():
    abstract = "We measured the response to light and compared the response with the previous measurements."
    item, _ = proposal(language="nl", abstract_inverted_index=word_positions(abstract),
                       biblio={"first_page": "S12", "last_page": "S19"},
                       open_access={"oa_status": "gold"}, primary_location=location(True))
    assert item["language"]["uri"].endswith("/nl_NL")
    assert item["abstract"] == {"en_GB": abstract}
    assert item["pages"] == "S12-S19"
    assert item["electronicVersions"][0]["accessType"]["uri"].endswith("/open")


def test_missing_optional_metadata():
    item, _ = proposal()
    assert "abstract" not in item and "pages" not in item
    assert item["language"]["uri"].endswith("/und")
    assert item["electronicVersions"][0]["accessType"]["uri"].endswith("/unknown")


def test_abstract_needing_review_and_single_page():
    abstract = "Dit onderzoek beschrijft de invloed van licht op de groei van jonge planten."
    item, row = proposal(language="en", abstract_inverted_index=word_positions(abstract),
                         biblio={"first_page": "S12"})
    assert "abstract" not in item
    assert row["abstract_for_review"] == abstract
    assert item["pages"] == "S12"


@pytest.mark.parametrize("status,loc,expected", [
    ("green", location(True), "unknown"), ("gold", location(False), "unknown"),
    ("green", dict(location(True), source={"type": "repository"}), "unknown"),
    ("closed", location(False), "closed"),
    ("gold", dict(location(True), landing_page_url="https://doi.org/10.1234/other"), "unknown"),
])
def test_doi_access(status, loc, expected):
    item, _ = proposal(open_access={"oa_status": status}, primary_location=loc)
    assert item["electronicVersions"][0]["accessType"]["uri"].endswith("/" + expected)


def test_apply_preserves_reviewed_article(tmp_path, monkeypatch):
    import json
    from unittest.mock import Mock

    import pandas as pd
    import apply_updates_to_pure as apply

    abstract = "Our results show how the response changes when the amount of light increases."
    item, _ = proposal(language="en", abstract_inverted_index=word_positions(abstract),
                       biblio={"first_page": "1", "last_page": "9"},
                       open_access={"oa_status": "hybrid"}, primary_location=location(True))
    monkeypatch.setenv("BTP_OUTPUT_DIR", str(tmp_path))
    lookup = Mock(status_code=200, json=lambda: {"count": 0, "items": []})
    monkeypatch.setattr(apply.session, "post", Mock(return_value=lookup))
    put = Mock(return_value=Mock(status_code=201, json=lambda: {"uuid": "saved"}))
    monkeypatch.setattr(apply.pure_researchoutputs.session, "put", put)
    rows = pd.DataFrame([{"doi": "10.1234/example", "to_be_updated": "X", "updated": ""}])
    apply.process_research_output("review.csv", rows, [item])
    assert json.loads(put.call_args.kwargs["data"]) == item
    assert rows.loc[0, "updated"].lower() == "x"
