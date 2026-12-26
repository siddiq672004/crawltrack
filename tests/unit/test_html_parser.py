from crawltrack.parsers.html_parser import parse_html


def test_parse_html_extracts_page_information() -> None:
    html = """
    <html>
        <head>
            <title>CrawlTrack Guide</title>
            <meta name="description" content="A guide to web crawling">
        </head>
        <body>
            <h1>Introduction</h1>
            <h2>Getting Started</h2>
            <a href="https://example.com/about">About</a>
            <a href="/contact">Contact</a>
            <a href="blog">Blog</a>
        </body>
    </html>
    """

    result = parse_html(html, "https://example.com/docs/page")

    assert result.title == "CrawlTrack Guide"
    assert result.description == "A guide to web crawling"
    assert result.headings == ["Introduction", "Getting Started"]
    assert result.links == [
        "https://example.com/about",
        "https://example.com/contact",
        "https://example.com/docs/blog",
    ]


def test_parse_html_handles_missing_information() -> None:
    result = parse_html(
        "<html><body><p>Hello</p></body></html>",
        "https://example.com",
    )

    assert result.title is None
    assert result.description is None
    assert result.headings == []
    assert result.links == []


def test_parse_html_handles_empty_input() -> None:
    result = parse_html("", "https://example.com")

    assert result.title is None
    assert result.description is None
    assert result.headings == []
    assert result.links == []


def test_parse_html_ignores_unsupported_links() -> None:
    html = """
    <html>
        <body>
            <a href="https://example.com/about">HTTPS</a>
            <a href="http://example.com/contact">HTTP</a>
            <a href="javascript:alert(1)">JavaScript</a>
            <a href="mailto:test@example.com">Email</a>
            <a href="tel:+911234567890">Phone</a>
            <a href="#section">Section</a>
            <a href="">Empty</a>
        </body>
    </html>
    """

    result = parse_html(html, "https://example.com")

    assert result.links == [
        "https://example.com/about",
        "http://example.com/contact",
    ]


def test_parse_html_removes_duplicate_links() -> None:
    html = """
    <html>
        <body>
            <a href="/about">About</a>
            <a href="/contact">Contact</a>
            <a href="/about">About Again</a>
            <a href="https://example.com/contact">Contact Again</a>
        </body>
    </html>
    """

    result = parse_html(html, "https://example.com")

    assert result.links == [
        "https://example.com/about",
        "https://example.com/contact",
    ]
