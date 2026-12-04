"""Which links the Spider's bulk link reports hold.

A report in this table lists the links the Spider's export of the same name
lists; each definition was checked against SEO Spider 25.2 exports. A report
that is not here still returns every link.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from screamingfrog.filters.population import population_sql

_LINKS = "APP.LINKS"


@dataclass(frozen=True)
class LinkReport:
    # Condition on the link itself.
    where: Optional[str] = None
    # The target is one the GUI filter (tab, name) lists.
    target_filter: Optional[tuple[str, str]] = None
    # Condition on the crawled target ("APP.URLS").
    target_where: Optional[str] = None
    # Condition on the target address ("APP.UNIQUE_URLS"), crawled or not.
    target_url_where: Optional[str] = None


def _target(tab: str, name: str, where: Optional[str] = None) -> LinkReport:
    return LinkReport(where=where, target_filter=(tab, name))


def _hyperlink(condition: str) -> LinkReport:
    return LinkReport(where=f"{_LINKS}.LINK_TYPE = 1 AND {condition}")


_ANY_TARGET = "APP.URLS.ENCODED_URL IS NOT NULL"
_INTERNAL_OTHER_PAGE = f"{_LINKS}.SCOPE = 1 AND {_LINKS}.SRC_ID <> {_LINKS}.DST_ID"
_NOT_FOLLOWED = (
    f"({_LINKS}.NOFOLLOW = TRUE OR {_LINKS}.UGC = TRUE OR {_LINKS}.SPONSORED = TRUE)"
)
_NO_ANCHOR = (
    f"({_LINKS}.LINK_TEXT IS NULL OR TRIM({_LINKS}.LINK_TEXT) = '') "
    f"AND ({_LINKS}.ALT_TEXT IS NULL OR TRIM({_LINKS}.ALT_TEXT) = '')"
)
_IMAGE_LINK = f"{_LINKS}.LINK_TYPE = 4"
_LOCALHOST = " OR ".join(
    f"LOWER(ENCODED_URL) LIKE '{scheme}://{host}{end}%'"
    for scheme in ("http", "https")
    for host in ("localhost", "127.0.0.1")
    for end in ("/", ":")
)

_RESPONSE_CODE_REPORTS = {
    "success_(2xx)": "Success (2xx)",
    "redirection_(3xx)": "Redirection (3xx)",
    "redirection_(meta_refresh)": "Redirection (Meta Refresh)",
    "client_error_(4xx)": "Client Error (4xx)",
    "server_error_(5xx)": "Server Error (5xx)",
    "no_response": "No Response",
    "blocked_by_robots_txt": "Blocked by Robots.txt",
    "blocked_resource": "Blocked Resource",
}
_RESPONSE_CODE_SCOPES = {
    "": (
        "success_(2xx)", "redirection_(3xx)", "redirection_(meta_refresh)",
        "client_error_(4xx)", "server_error_(5xx)", "no_response",
        "blocked_by_robots_txt",
    ),
    "internal": (
        "success_(2xx)", "redirection_(3xx)", "redirection_(meta_refresh)",
        "client_error_(4xx)", "server_error_(5xx)", "blocked_by_robots_txt",
        "blocked_resource",
    ),
    "external": (
        "success_(2xx)", "redirection_(3xx)", "client_error_(4xx)",
        "server_error_(5xx)", "no_response", "blocked_by_robots_txt",
    ),
}
_DIRECTIVE_REPORTS = {
    "follow": "Follow",
    "index": "Index",
    "maximagepreview": "Max-Image-Preview",
    "maxsnippet": "Max-Snippet",
    "maxvideopreview": "Max-Video-Preview",
    "noarchive": "NoArchive",
    "nofollow": "Nofollow",
    "noimageindex": "NoImageIndex",
    "noindex": "Noindex",
    "none": "None",
    "noodp": "NoODP",
    "nosnippet": "NoSnippet",
    "notranslate": "NoTranslate",
    "noydir": "NoYDIR",
    "refresh": "Refresh",
    "unavailable_after": "Unavailable_After",
}
_CANONICAL_REPORTS = {
    "canonicalised": "Canonicalised",
    "contains_canonical": "Contains Canonical",
    "contains_fragment_url": "Contains Fragment URL",
    "missing": "Missing",
    "multiple": "Multiple",
    "multiple_conflicting": "Multiple Conflicting",
    "nonindexable_canonical": "Non-Indexable Canonical",
    "self_referencing": "Self Referencing",
}


def _response_code_reports() -> dict[str, LinkReport]:
    reports = {}
    for scope, slugs in _RESPONSE_CODE_SCOPES.items():
        for slug in slugs:
            name = _RESPONSE_CODE_REPORTS[slug]
            if scope:
                name = f"{scope.title()} {name}"
            key = f"{scope}_{slug}" if scope else slug
            reports[f"{key}_inlinks.csv"] = _target("Response Codes", name)
    return reports


LINK_REPORTS: dict[str, LinkReport] = {
    **_response_code_reports(),
    **{
        f"{slug}_inlinks.csv": _target("Directives", name)
        for slug, name in _DIRECTIVE_REPORTS.items()
    },
    **{
        f"{slug}_inlinks.csv": _target("Canonicals", name)
        for slug, name in _CANONICAL_REPORTS.items()
    },
    "all_image_inlinks.csv": _target("Images", "All"),
    "images_over_x_kb_inlinks.csv": _target("Images", "Over X KB"),
    "images_missing_alt_attribute_inlinks.csv": _target(
        "Images", "Missing Alt Attribute", f"{_IMAGE_LINK} AND {_LINKS}.ALT_TEXT IS NULL"
    ),
    "missing_size_attributes.csv": _target(
        "Images",
        "Missing Size Attributes",
        f"{_IMAGE_LINK} AND ({_LINKS}.IMAGE_WIDTH_ATTRIBUTE < 0 "
        f"OR {_LINKS}.IMAGE_HEIGHT_ATTRIBUTE < 0)",
    ),
    "images_with_alt_text_over_x_characters.csv": LinkReport(
        where=f"{_IMAGE_LINK} AND LENGTH({_LINKS}.ALT_TEXT) > 100",
        target_where=population_sql("image_target"),
    ),
    "all_anchor_text.csv": LinkReport(
        where=f"{_LINKS}.LINK_TYPE = 1", target_where=_ANY_TARGET
    ),
    "http_urls_inlinks.csv": LinkReport(
        target_where="APP.URLS.IS_INTERNAL = TRUE AND LOWER(APP.URLS.ENCODED_URL) LIKE 'http:%'"
    ),
    "https_urls_inlinks.csv": LinkReport(
        target_where="APP.URLS.IS_INTERNAL = TRUE AND LOWER(APP.URLS.ENCODED_URL) LIKE 'https:%'"
    ),
    "absolute_outlinks.csv": LinkReport(where=f"{_LINKS}.PATH_TYPE = 2"),
    "pathrelative_outlinks.csv": LinkReport(where=f"{_LINKS}.PATH_TYPE = 3"),
    "rootrelative_outlinks.csv": LinkReport(where=f"{_LINKS}.PATH_TYPE = 4"),
    "protocolrelative_outlinks.csv": LinkReport(where=f"{_LINKS}.PATH_TYPE = 5"),
    "external_links.csv": _hyperlink(f"{_LINKS}.SCOPE = 2"),
    "outlinks_to_localhost.csv": LinkReport(
        where=f"{_LINKS}.LINK_TYPE = 1 AND {_LINKS}.SRC_ID <> {_LINKS}.DST_ID",
        target_url_where=_LOCALHOST,
    ),
    "unsafe_crossorigin_links.csv": _hyperlink(
        f"{_LINKS}.SCOPE = 2 AND LOWER({_LINKS}.TARGET) = '_blank' "
        f"AND {_LINKS}.NOOPENER = FALSE AND {_LINKS}.NOREFERRER = FALSE"
    ),
    "internal_nofollow_outlinks.csv": _hyperlink(f"{_INTERNAL_OTHER_PAGE} AND {_NOT_FOLLOWED}"),
    "internal_outlinks_with_no_anchor_text.csv": _hyperlink(
        f"{_INTERNAL_OTHER_PAGE} AND {_NO_ANCHOR}"
    ),
}
