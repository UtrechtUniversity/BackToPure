import pandas as pd
import json
from nameparser import HumanName
from datetime import datetime
import pathlib
# import ricgraph as rcg
import requests
from workflow_http import request_read, json_object
import configparser
import os
import logging
from logging_config import setup_logging

logger = setup_logging('btp', level=logging.INFO)
from config import DEFAULTS
from typing import Dict, Tuple, List
import html
import unicodedata
from langdetect import DetectorFactory, LangDetectException, detect_langs

DetectorFactory.seed = 0

# Preferred classifications from Pure's research-outputs/allowed-languages.
LANGUAGE_LOCALES = {
    locale.split("_")[0]: locale for locale in (
        "en_GB nl_NL de_DE fr_FR es_ES it_IT ar_SA he_IL pl_PL pt_PT ru_RU is_IS "
        "ca_ES lv_LV bs_BA et_EE ko_KR hr_HR fa_IR tg_TJ cs_CZ uk_UA hu_HU lt_LT "
        "ro_RO sk_SK sl_SI vi_VN id_ID cy_GB ga_IE lad mul"
    ).split()
}



# # ######################################################
# # Mapping from OpenAlex research output types to Ricgraph research output types.
# # ######################################################
# ROTYPE_MAPPING_OPENALEX = {
#     'article': rcg.ROTYPE_JOURNAL_ARTICLE,
#     'book': rcg.ROTYPE_BOOK,
#     'book-chapter': rcg.ROTYPE_BOOKCHAPTER,
#     'dataset': rcg.ROTYPE_DATASET,
#     'dissertation': rcg.ROTYPE_PHDTHESIS,
#     'editorial': rcg.ROTYPE_EDITORIAL,
#     'erratum': rcg.ROTYPE_MEMORANDUM,
#     'letter': rcg.ROTYPE_LETTER,
#     'monograph': rcg.ROTYPE_BOOK,
#     'other': rcg.ROTYPE_OTHER_CONTRIBUTION,
#     'paratext': rcg.ROTYPE_OTHER_CONTRIBUTION,
#             # OpenAlex 'paratext': stuff that's in scholarly venue (like a journal)
#             # but is about the venue rather than a scholarly work properly speaking.
#             # https://docs.openalex.org/api-entities/works/work-object.
#     'peer-review': rcg.ROTYPE_REVIEW,
#     'posted-content': rcg.ROTYPE_PREPRINT,
#     'proceedings': rcg.ROTYPE_CONFERENCE_ARTICLE,
#     'proceedings-article': rcg.ROTYPE_CONFERENCE_ARTICLE,
#     'reference-entry': rcg.ROTYPE_ENTRY,
#     'report': rcg.ROTYPE_REPORT
# }

def _debug_output_path() -> pathlib.Path:
    output_dir = pathlib.Path(os.environ.get("BTP_OUTPUT_DIR", "output/openalex_cache"))
    output_dir.mkdir(parents=True, exist_ok=True)
    return output_dir / "all_responses.json"


def get_jsons_from_open_alex(dois):
    OPENALEX_HEADERS = {'Accept': 'application/json',
                        # The following will be read in __main__
                        'User-Agent': 'mailto:d.h.j.grotebeverborg@uu.nl'
                        }
    OPENALEX_MAX_RECS_TO_HARVEST = 1
    all_responses = []


    for item in dois:
        doi = 'doi.org/'  +  item
        url = 'https://api.openalex.org/works/' + doi
        try:
            response = request_read(requests.get, url, headers=OPENALEX_HEADERS, allowed_status=(404,))
            if response.status_code == 200:
                all_responses.append(json_object(response))
            else:
                print(f"Failed to retrieve data for DOI {item}. Status code: {response.status_code}")
        except requests.exceptions.RequestException as e:
            print(f"An error occurred while fetching data for DOI {item}: {e}")

    with open(_debug_output_path(), 'w', encoding='utf-8') as f:
        json.dump(all_responses, f, ensure_ascii=False, indent=4)

    return all_responses

def extract_journal_issn(publication):
    primary_location = publication.get('primary_location') or {}
    source = primary_location.get('source', {})
    if source:
        return source.get('issn_l', 'No ISSN')
    else:
        return 'No ISSN'

# Function to extract relevant data from OpenAlex JSON and format it into a DataFrame
def extract_keywords(publication):
    # Extract keywords
    extracted_keywords = [item['display_name'] for item in publication['keywords']]

    return extracted_keywords


def reconstruct_abstract(index):
    if not isinstance(index, dict):
        return ""
    words = {}
    for word, positions in index.items():
        if not isinstance(word, str) or not isinstance(positions, list):
            return ""
        for pos in positions:
            if type(pos) is not int or pos < 0 or pos in words:
                return ""
            words[pos] = word
    if not words or max(words) != len(words) - 1:
        return ""
    return " ".join(words[i] for i in range(len(words)))


def article_metadata(publication, doi):
    abstract = reconstruct_abstract(publication.get("abstract_inverted_index"))
    english = False
    if len(abstract.split()) >= 8:
        try:
            language = detect_langs(abstract)[0]
            english = language.lang == "en" and language.prob >= 0.95
        except LangDetectException:
            pass

    biblio = publication.get("biblio") or {}
    pages = [str(biblio[k]).strip() for k in ("first_page", "last_page") if biblio.get(k)]
    locale = LANGUAGE_LOCALES.get(publication.get("language"))
    return {
        "abstract": html.escape(abstract) if english else "",
        "abstract_for_review": "" if english else abstract,
        "pages": "-".join(dict.fromkeys(pages)),
        "doi_access": doi_access(publication, doi),
        "language_uri": "/dk/atira/pure/core/languages/" + locale if locale else DEFAULTS["language_uri"],
    }


def doi_access(publication, doi):
    location = publication.get("primary_location") or {}
    source = location.get("source") or {}
    landing = (location.get("landing_page_url") or "").lower()
    doi_urls = {scheme + host + "/" + doi.lower()
                for scheme in ("https://", "http://") for host in ("doi.org", "dx.doi.org")}
    if (landing not in doi_urls or source.get("type") != "journal"
            or location.get("version") != "publishedVersion"):
        return "unknown"
    status = (publication.get("open_access") or {}).get("oa_status")
    if location.get("is_oa") is True and status in {"gold", "diamond", "hybrid", "bronze"}:
        return "open"
    if location.get("is_oa") is False and status == "closed":
        return "closed"
    return "unknown"


def clean_title(title: str) -> str:
    # Replace smart quotes and dashes with plain equivalents
    replacements = {
        "“": '"',
        "”": '"',
        "‘": "'",
        "’": "'",
        "‐": "-",
        "–": "-",  # en-dash
        "—": "-",  # em-dash
        "\u2028": " ",  # line separator
        "\u2029": " ",  # paragraph separator
        "\xa0": " ",    # non-breaking space
    }
    for bad, good in replacements.items():
        title = title.replace(bad, good)

    # Normalize to NFKC to reduce exotic characters
    title = unicodedata.normalize("NFKC", title)

    # Escape any residual HTML special chars
    return html.escape(title)



def transform_openalex_to_df(openalex_data: Dict) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Transforms OpenAlex publication data into a DataFrame for processing and update.
    Splits into processed and not-processed based on required field presence.
    """
    processed_publications = []
    not_processed_publications = []

    openalex_results = openalex_data.get('results', []) if isinstance(openalex_data, dict) else []
    if not openalex_results and isinstance(openalex_data, dict):
        by_doi = openalex_data.get('by_doi', {})
        if isinstance(by_doi, dict):
            openalex_results = list(by_doi.values())

    openalex_data = openalex_results

    for publication in openalex_data:
        try:
            title_raw = publication.get('title') or ''
            doi = publication.get('doi') or ''
            doi = doi.split("doi.org/")[1] if "doi.org/" in doi else doi
            typeb = publication.get('type') or ''
            publication_date = publication.get('publication_date', '')
            year, month, day = extract_date_components(publication_date) if publication_date else (None, None, None)
            contributors = parse_contributors(publication.get('authorships', []))
            keywords = extract_keywords(publication)
            issn = extract_journal_issn(publication)
            title = clean_title(title_raw)
            # Validate required fields
            required_fields = {
                "title": title,
                "typeb": typeb,
                "doi": doi,
                "year": year,
                "contributors": contributors
            }
            missing_fields = [k for k, v in required_fields.items() if not v]

            if missing_fields:
                pub_id = publication.get('id', 'Unknown')
                logger.info(f"Publication ID {pub_id} not processed. Missing fields: {' '.join(missing_fields)}")
                not_processed_publications.append(publication)
                continue

            processed_publications.append({
                'research_output_id': publication.get('id', 'No id'),
                'title': title,
                'type': typeb,  # was mistakenly using undefined `type`
                'peer_review': DEFAULTS.getboolean('peer_review'),
                'doi': doi,
                'publication_date': publication_date,
                'submission_year': year,
                'publication_year': year,
                'publication_month': month,
                'publication_day': day,
                'contributors': contributors,
                'keywords': keywords,
                'journal_issn': issn,
                'language_term': 'Undefined/Unknown',
                'language_uri': DEFAULTS['language_uri'],
                'visibility_key': DEFAULTS['visibility_key'],
                'workflow_step': DEFAULTS['workflow_step'],
                **(article_metadata(publication, doi) if typeb == 'article' else {})
            })

        except Exception as e:
            pub_id = publication.get('id', 'Unknown')
            logger.error(f"Unexpected error processing publication {pub_id}: {e}")
            not_processed_publications.append(publication)

    df_processed = pd.DataFrame(processed_publications)
    df_not_processed = pd.DataFrame(not_processed_publications)

    return df_processed, df_not_processed


def parse_contributors(contributors):
    parsed_contributors = []

    for author in contributors:
        author_details = author.get('author', {})
        name = author_details.get('display_name', 'Unknown Author')
        orcid = extract_orcid_id(author_details.get('orcid', ''))
        openalex_id = author_details.get('id', 'No OpenAlex ID')

        # Parse the name using nameparser
        human_name = HumanName(name)
        first_name = human_name.first
        last_name = human_name.last

        # Create a dictionary of IDs
        ids_dict = {}
        if orcid:
            ids_dict['ORCID'] = orcid
        if openalex_id:
            ids_dict['OpenAlex'] = openalex_id

            # Create a dictionary for affiliations
            affiliations_dict = {}
            for institution in author.get('institutions', []):
                institution_openalex_id = institution.get('id', 'No Institution OpenAlex ID')
                institution_ror = institution.get('ror', 'No ROR ID')

                if institution_openalex_id:
                    affiliations_dict['OpenAlex'] = institution_openalex_id
                if institution_ror:
                    affiliations_dict['ROR'] = institution_ror

            parsed_contributors.append({
                'name': name,
                'first_name': first_name,
                'last_name': last_name,
                'ids': ids_dict,
                'affiliations': affiliations_dict
            })



    return parsed_contributors

def extract_date_components(date_string):
    try:
        # Parse the date string into a datetime object
        date_obj = datetime.strptime(date_string, '%Y-%m-%d')
        # Extract year, month, and day
        return date_obj.year, date_obj.month, date_obj.day
    except ValueError:
        # Return None or default values if the date string is not in the expected format
        return None, None, None

# Transform OpenAlex data to DataFrame


def extract_orcid_id(orcid):
    # Check if the ORCID is in URL format
    if orcid and orcid.startswith('https://orcid.org/'):
        # Extract just the ID part
        return orcid.split('/')[-1]
    elif orcid:
        # Return the ORCID as is, assuming it's already in the correct format
        return orcid
    else:
        # Return an empty string if orcid is None
        return ''

if __name__ == '__main__':
    # Get the directory of the current script
    script_directory = os.path.dirname(os.path.abspath(__file__))

    # Print the directory
    print(f"The script is located in: {script_directory}")
    # Load the configuration file
    config_path = 'config.ini'
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"The configuration file {config_path} does not exist.")
    config = configparser.ConfigParser()
    config.read(config_path)

    # Get the minimal fields and defaults from the config file
    FIELDS = config.get('FIELDS', 'article').split(', ')
    DEFAULTS = {key: config.get('DEFAULTS', key) for key in config.options('DEFAULTS')}
# OPENALEX_HEADERS = {'Accept': 'application/json',
#                     # The following will be read in __main__
#                     'User-Agent': 'mailto:d.h.j.grotebeverborg@uu.nl'
#                     }
# OPENALEX_MAX_RECS_TO_HARVEST = 3
# doi = 'doi.org/10.1002/ijc.34742'
# url = 'https://api.openalex.org/works/' + doi
# response = request_read(requests.get, url, headers=OPENALEX_HEADERS, allowed_status=(404,))
#
# print (response.text)
