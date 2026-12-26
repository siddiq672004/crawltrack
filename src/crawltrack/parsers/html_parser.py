from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup


@dataclass(frozen=True, slots=True)
class ParsedPage:
    """Structured information extracted from an HTML page."""

    title: str | None
    description: str | None
    headings: list[str]
    links: list[str]


def parse_html(html: str, base_url: str) -> ParsedPage:
    """Extract useful information from HTML content."""

    soup = BeautifulSoup(html, "html.parser")

    title_tag = soup.find("title")
    title = title_tag.get_text(strip=True) if title_tag else None

    description_tag = soup.find(
        "meta",
        attrs={"name": "description"},
    )

    # description = (
    #     description_tag.get("content")
    #     if description_tag
    #     else None
    # )
    description_value = description_tag.get("content") if description_tag else None

    description = description_value if isinstance(description_value, str) else None

    headings = [heading.get_text(" ", strip=True) for heading in soup.find_all(["h1", "h2", "h3"])]

    # links: list[str] = []
    links: list[str] = []
    seen_links: set[str] = set()

    for link in soup.find_all("a", href=True):
        href_value = link.get("href")

        if not isinstance(href_value, str):
            continue

        href = href_value.strip()

        if not href or href.startswith("#"):
            continue

        absolute_url = urljoin(base_url, href)
        scheme = urlsplit(absolute_url).scheme.lower()

        if scheme in ("http", "https") and absolute_url not in seen_links:
            links.append(absolute_url)
            seen_links.add(absolute_url)

    return ParsedPage(
        title=title,
        description=description,
        headings=headings,
        links=links,
    )
