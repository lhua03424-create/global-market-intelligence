"""Strict official listing adapters. No scripts, article downloads or pagination."""
import hashlib
import re
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit


class ListingError(ValueError):
    """Distinguishes a changed page layout from links that no longer match.

    The state database keeps only this code, never page content, so the next
    attempt must be diagnosable from the code alone.
    """
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class Node:
    def __init__(self, tag="", attrs=()):
        self.tag, self.attrs, self.children = tag, dict(attrs), []

    def walk(self):
        yield self
        for child in self.children:
            if isinstance(child, Node):
                yield from child.walk()

    def text(self):
        return " ".join(child.text() if isinstance(child, Node) else child for child in self.children)

    def has_class(self, name):
        return name in self.attrs.get("class", "").split()


class Tree(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = Node()
        self.stack = [self.root]

    def handle_starttag(self, tag, attrs):
        node = Node(tag, attrs)
        self.stack[-1].children.append(node)
        if tag not in ("area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"):
            self.stack.append(node)

    def handle_endtag(self, tag):
        for index in range(len(self.stack)-1, 0, -1):
            if self.stack[index].tag == tag:
                del self.stack[index:]
                break

    def handle_data(self, data):
        if self.stack[-1].tag not in ("script", "style"):
            self.stack[-1].children.append(data)


def parse(payload, fetched_at, source):
    from .news import official_url
    if len(payload) > 5 * 1024 * 1024 or b"\x00" in payload:
        raise ValueError("Invalid listing")
    page = Tree()
    page.feed(payload.decode("utf-8-sig"))
    patterns = {"TREASURY": r"/news/press-releases/[A-Za-z0-9-]+",
                "OFAC": r"/recent-actions/\d{8}(?:-\d+)?",
                "CFTC": r"/PressRoom/PressReleases/\d+-\d+"}
    pattern = patterns[source.code]
    if source.code == "CFTC":
        containers = [n for n in page.root.walk() if n.tag == "tr"]
    else:
        containers = [n for n in page.root.walk() if n.has_class("views-row")]
    records, seen = [], set()
    for container in containers:
        for link in container.walk():
            if link.tag != "a":
                continue
            url = urljoin(source.feed_url, link.attrs.get("href", ""))
            if not official_url(url, source.code) or not re.fullmatch(pattern, urlsplit(url).path):
                continue
            title = " ".join(link.text().split())
            if not title or url in seen:
                continue
            seen.add(url)
            # List dates have no timezone/time. Preserve their text, never add midnight.
            text = " ".join(container.text().split())
            date = re.search(r"\b(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, \d{4}\b|\b\d{2}/\d{2}/\d{4}\b", text)
            records.append(dict(id=hashlib.sha256((source.code + '\n' + url).encode()).hexdigest(),
                title=title, url=url, source_name=source.name, source_feed_url=source.feed_url,
                source_guid=None, published_at=None, published_at_raw=date.group(0) if date else None,
                fetched_at=fetched_at, source_code=source.code, country_region=source.country_region,
                category=source.category))
            records[-1]['withdrawal_evidence'] = '[WITHDRAWN]' if title.upper().startswith('[WITHDRAWN]') else None
    if not records:
        # An empty page and a page whose item class moved look identical in the
        # state database once both collapse into one ValueError.
        if not containers:
            raise ListingError('listing_structure_missing', 'Official listing structure missing')
        raise ListingError('listing_links_missing', 'Official listing has no matching entries')
    return records, ["List dates lack precise publication time; stored as null"]
