"""Small official-source registry. URLs verified against publisher directories."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Source:
    code: str
    name: str
    feed_url: str
    hosts: tuple
    category: str
    country_region: str = "US"
    recurring_link: bool = False
    format: str = "xml"
    min_interval: int = 300
    availability_note: str = ""
    disabled_reason: str = ""
    retry_limit: int = 0


SOURCES = {
    "FED": Source("FED", "Board of Governors of the Federal Reserve System",
                  "https://www.federalreserve.gov/feeds/press_all.xml",
                  ("www.federalreserve.gov",), "central_bank"),
    "BLS": Source("BLS", "U.S. Bureau of Labor Statistics",
                  "https://www.bls.gov/feed/empsit.rss",
                  ("www.bls.gov", "bls.gov"), "employment", recurring_link=True,
                  disabled_reason="blocked_by_upstream",
                  availability_note="Legacy endpoint frozen after repeated HTTP 403; historical state retained"),
    "BLS_EMPLOYMENT": Source("BLS_EMPLOYMENT", "U.S. Bureau of Labor Statistics — Employment Situation RSS",
                  "https://blsmon1.bls.gov/feed/empsit.rss", ("blsmon1.bls.gov",),
                  "employment", recurring_link=True, min_interval=900,
                  availability_note="Directory-gated official Employment Situation RSS; no fallback"),
    "EIA": Source("EIA", "U.S. Energy Information Administration",
                  "https://www.eia.gov/rss/todayinenergy.xml",
                  ("www.eia.gov", "eia.gov"), "energy"),
    "SEC": Source("SEC", "U.S. Securities and Exchange Commission",
                  "https://www.sec.gov/Archives/edgar/xbrlrss.all.xml",
                  ("www.sec.gov",), "company_filing"),
    "TREASURY": Source("TREASURY", "U.S. Department of the Treasury",
                       "https://home.treasury.gov/news/press-releases", ("home.treasury.gov",),
                       "fiscal_policy", format="html", min_interval=1800,
                       availability_note="Official press release list; no current machine feed verified", retry_limit=3),
    "OFAC": Source("OFAC", "Office of Foreign Assets Control, U.S. Department of the Treasury",
                   "https://ofac.treasury.gov/recent-actions", ("ofac.treasury.gov",), "sanctions",
                   format="html", min_interval=1800,
                   availability_note="RSS retired 2025-01-31; official Recent Actions list"),
    "CFTC": Source("CFTC", "U.S. Commodity Futures Trading Commission",
                   "https://www.cftc.gov/PressRoom/PressReleases", ("www.cftc.gov",), "derivatives_regulation",
                   format="html", min_interval=1800,
                   availability_note="RSS temporarily disabled since October 2026; official press release list"),
    "ECB": Source("ECB", "European Central Bank", "https://www.ecb.europa.eu/rss/press.html",
                  ("www.ecb.europa.eu",), "central_bank", "EURO_AREA"),
    "BOJ": Source("BOJ", "Bank of Japan", "https://www.boj.or.jp/en/rss/whatsnew.xml",
                  ("www.boj.or.jp",), "central_bank", "JP"),
    "OPEC": Source("OPEC", "Organization of the Petroleum Exporting Countries",
                   "https://www.opec.org/press-releases.html", ("www.opec.org",), "energy", "MULTINATIONAL",
                   format="html", min_interval=1800, disabled_reason="blocked_by_upstream",
                   availability_note="Official list returned HTTP 403; disabled, no bypass or automatic probing"),
    "BEA": Source("BEA", "U.S. Bureau of Economic Analysis", "https://apps.bea.gov/rss/rss.xml",
                  ("apps.bea.gov", "www.bea.gov", "bea.gov"), "economic_statistics", min_interval=1020),
    "WHITEHOUSE": Source("WHITEHOUSE", "The White House", "https://www.whitehouse.gov/news/feed/",
                         ("www.whitehouse.gov",), "government_policy", min_interval=900),
    "EU_COMMISSION": Source("EU_COMMISSION", "European Commission Press Corner",
                            "https://ec.europa.eu/commission/presscorner/api/rss?language=en",
                            ("ec.europa.eu",), "eu_policy", "EU", min_interval=900),
    "GDELT": Source("GDELT", "GDELT 2.0 GKG",
                    "https://data.gdeltproject.org/gdeltv2/lastupdate.txt", ("data.gdeltproject.org",),
                    "discovery", "GLOBAL", format="gkg", min_interval=900,
                    availability_note="Discovery metadata only; unverified, not an official event confirmation"),
}

NEW_SOURCES = ("TREASURY", "OFAC", "CFTC", "ECB", "BOJ", "OPEC", "BEA")
VERSIONED_SOURCES = NEW_SOURCES + ('WHITEHOUSE', 'EU_COMMISSION')


def get_source(code):
    return SOURCES[code]
