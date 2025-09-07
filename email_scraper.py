#!/usr/bin/env python3
"""
Ultimate Async Email Scraper

Features:
- Async crawling with aiohttp
- Controlled BFS crawl with per-domain caps and global concurrency
- Prioritizes contact/about/sitemap pages
- Skips non-HTML assets
- Randomized delays, rotating User-Agent per request
- Integrated ProxyPool: fetches free proxies, tests, rotates, bans
- Extracts emails (regex, mailto, JSON-LD, obfuscations), phones, social links
- CSV outputs: emails_out.csv and watched_matches.csv
- Optional SQLite (crawler.db) for dedupe/resume
- Interactive watched email input (paste up to 1000 emails)
- Windows compatible

Usage examples:
  python email_scraper.py --input websites.csv --interactive
  python email_scraper.py --input websites.csv --out emails_out.csv --global-concurrency 50 --per-domain 3 --max-pages 50
  python email_scraper.py --input websites.csv --no-proxies --no-sqlite
"""

from __future__ import annotations

import asyncio
import csv
import json
import os
import random
import re
import signal
import sqlite3
import sys
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Deque, Dict, Iterable, List, Optional, Set, Tuple

import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse, urldefrag
import tldextract


DEFAULT_USER_AGENTS: List[str] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.0 Mobile/15A372 Safari/604.1",
    "Mozilla/5.0 (iPad; CPU OS 16_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.6 Mobile/15E148 Safari/604.1",
]


DEFAULT_OUTPUT_CSV = "emails_out.csv"
DEFAULT_WATCHED_MATCHES_CSV = "watched_matches.csv"
DEFAULT_SQLITE_DB = "crawler.db"


NON_HTML_EXTENSIONS: Set[str] = {
    ".jpg", ".jpeg", ".png", ".gif", ".bmp", ".svg", ".webp",
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".zip", ".rar", ".7z", ".gz", ".tar",
    ".css", ".js", ".mp3", ".mp4", ".avi", ".mov", ".wmv",
}


EMAIL_REGEX = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")

OBFUSCATED_EMAIL_REGEX = re.compile(
    r"([\w.\-+]+)\s*(?:\[at\]|\(at\)|\sat\s|\sat\b|@)\s*([\w.\-]+)\s*(?:\[dot\]|\(dot\)|\sdot\s|\.|\bdot\b)\s*([a-zA-Z]{2,})",
    re.IGNORECASE,
)

PHONE_REGEX = re.compile(r"(?:\+\d{1,3}[\s-]?)?(?:\(?\d{2,4}\)?[\s-]?)?\d{3,4}[\s-]?\d{3,4}")

SOCIAL_DOMAINS = {
    "linkedin.com", "facebook.com", "fb.com", "instagram.com", "twitter.com", "x.com", "t.me", "telegram.me",
}


def now_iso() -> str:
    return datetime.utcnow().isoformat(timespec="seconds") + "Z"


def normalize_url(url: str) -> str:
    url, _ = urldefrag(url)
    return url


def is_probably_html(url: str) -> bool:
    path = urlparse(url).path.lower()
    for ext in NON_HTML_EXTENSIONS:
        if path.endswith(ext):
            return False
    return True


def canonical_domain(url: str) -> str:
    parsed = urlparse(url)
    if not parsed.netloc:
        return ""
    tld = tldextract.extract(parsed.netloc)
    base = ".".join([p for p in [tld.domain, tld.suffix] if p])
    return base.lower()


def ensure_absolute_url(base_url: str, href: str) -> Optional[str]:
    if not href:
        return None
    href = href.strip()
    if href.startswith("javascript:") or href.startswith("mailto:") or href.startswith("tel:"):
        return href
    if href.startswith("#"):
        return None
    try:
        return urljoin(base_url, href)
    except Exception:
        return None


def prioritize_links(links: Iterable[str]) -> List[str]:
    priority_keywords = ["contact", "about", "support", "help", "sitemap"]
    scored: List[Tuple[int, str]] = []
    for link in links:
        path = urlparse(link).path.lower()
        score = 0
        for kw in priority_keywords:
            if kw in path:
                score -= 10
        if path.endswith("sitemap.xml"):
            score -= 15
        scored.append((score, link))
    scored.sort(key=lambda t: t[0])
    return [l for _s, l in scored]


@dataclass
class ScrapeResult:
    domain: str
    email: str
    source_url: str
    found_at: str


class ProxyPool:
    def __init__(self, session: aiohttp.ClientSession, test_timeout: float = 8.0) -> None:
        self.session = session
        self.test_timeout = test_timeout
        self._proxies: Deque[str] = deque()
        self._banned: Set[str] = set()
        self._lock = asyncio.Lock()

    async def fetch_free_proxies(self) -> None:
        sources = [
            "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&timeout=6000&country=all&ssl=all&anonymity=all",
            "https://api.proxyscrape.com/v2/?request=getproxies&protocol=https&timeout=6000&country=all&ssl=all&anonymity=all",
        ]
        candidates: Set[str] = set()
        for src in sources:
            try:
                async with self.session.get(src, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        text = await resp.text()
                        for line in text.splitlines():
                            proxy = line.strip()
                            if proxy and ":" in proxy:
                                candidates.add(proxy)
            except Exception:
                continue

        async def test_proxy(proxy: str) -> Optional[str]:
            url = "https://httpbin.org/ip"
            try:
                async with self.session.get(
                    url,
                    proxy=f"http://{proxy}",
                    headers={"User-Agent": random.choice(DEFAULT_USER_AGENTS)},
                    timeout=aiohttp.ClientTimeout(total=self.test_timeout),
                ) as resp:
                    if resp.status == 200:
                        return proxy
            except Exception:
                return None
            return None

        tasks = [asyncio.create_task(test_proxy(p)) for p in list(candidates)[:200]]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        working = [r for r in results if isinstance(r, str) and r]
        random.shuffle(working)

        async with self._lock:
            for p in working:
                if p not in self._banned:
                    self._proxies.append(p)

    async def get_proxy(self) -> Optional[str]:
        async with self._lock:
            trials = 0
            while self._proxies and trials < len(self._proxies):
                p = self._proxies.popleft()
                if p not in self._banned:
                    self._proxies.append(p)
                    return p
                trials += 1
            return None

    async def ban(self, proxy: Optional[str]) -> None:
        if not proxy:
            return
        async with self._lock:
            self._banned.add(proxy)

    async def size(self) -> int:
        async with self._lock:
            return len(self._proxies)


class SQLiteStore:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._ensure_schema()

    def _ensure_schema(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            c = conn.cursor()
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS visited (
                    url TEXT PRIMARY KEY,
                    visited_at TEXT
                );
                """
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS emails (
                    domain TEXT,
                    email TEXT,
                    source_url TEXT,
                    found_at TEXT,
                    PRIMARY KEY (domain, email, source_url)
                );
                """
            )
            conn.commit()

    def mark_visited(self, url: str) -> None:
        with sqlite3.connect(self.db_path) as conn:
            c = conn.cursor()
            c.execute("INSERT OR REPLACE INTO visited(url, visited_at) VALUES (?, ?)", (url, now_iso()))
            conn.commit()

    def is_visited(self, url: str) -> bool:
        with sqlite3.connect(self.db_path) as conn:
            c = conn.cursor()
            c.execute("SELECT 1 FROM visited WHERE url = ? LIMIT 1", (url,))
            return c.fetchone() is not None

    def store_email(self, result: ScrapeResult) -> None:
        with sqlite3.connect(self.db_path) as conn:
            c = conn.cursor()
            c.execute(
                "INSERT OR REPLACE INTO emails(domain, email, source_url, found_at) VALUES (?, ?, ?, ?)",
                (result.domain, result.email, result.source_url, result.found_at),
            )
            conn.commit()


class EmailScraper:
    def __init__(
        self,
        input_csv: str,
        output_csv: str = DEFAULT_OUTPUT_CSV,
        watched_matches_csv: str = DEFAULT_WATCHED_MATCHES_CSV,
        use_proxies: bool = True,
        global_concurrency: int = 50,
        per_domain_concurrency: int = 3,
        max_pages_per_domain: int = 50,
        max_links_to_follow: int = 100,
        delay_min: float = 0.5,
        delay_max: float = 2.5,
        timeout_total: float = 25.0,
        enable_sqlite: bool = True,
        sqlite_path: str = DEFAULT_SQLITE_DB,
        interactive_watched: bool = False,
    ) -> None:
        self.input_csv = input_csv
        self.output_csv = output_csv
        self.watched_matches_csv = watched_matches_csv
        self.use_proxies = use_proxies
        self.global_concurrency = global_concurrency
        self.per_domain_concurrency = per_domain_concurrency
        self.max_pages_per_domain = max_pages_per_domain
        self.max_links_to_follow = max_links_to_follow
        self.delay_min = delay_min
        self.delay_max = delay_max
        self.timeout_total = timeout_total
        self.enable_sqlite = enable_sqlite
        self.sqlite_path = sqlite_path
        self.interactive_watched = interactive_watched

        self.domains: List[str] = []
        self.visited: Set[str] = set()
        self.domain_to_queue: Dict[str, Deque[str]] = defaultdict(deque)
        self.domain_to_count: Dict[str, int] = defaultdict(int)
        self.domain_semaphores: Dict[str, asyncio.Semaphore] = {}
        self.watched_emails: Set[str] = set()
        self.results_written = 0
        self.matches_written = 0

        self.sqlite_store = SQLiteStore(self.sqlite_path) if self.enable_sqlite else None
        self._csv_out_file = None
        self._csv_out_writer: Optional[csv.writer] = None
        self._csv_match_file = None
        self._csv_match_writer: Optional[csv.writer] = None

    def load_input_domains(self) -> None:
        if not os.path.exists(self.input_csv):
            raise FileNotFoundError(f"Input CSV not found: {self.input_csv}")
        domains: List[str] = []
        with open(self.input_csv, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            for row in reader:
                if not row:
                    continue
                raw = row[0].strip()
                if not raw:
                    continue
                if not raw.startswith("http://") and not raw.startswith("https://"):
                    raw = "https://" + raw
                domains.append(raw)
        seen_bases: Set[str] = set()
        for u in domains:
            base = canonical_domain(u)
            if base and base not in seen_bases:
                self.domains.append(u)
                seen_bases.add(base)

    def prompt_watched_emails(self) -> None:
        if not self.interactive_watched:
            return
        print("Paste up to 1000 watched emails (newline-separated). End with an empty line:")
        entries: List[str] = []
        while len(entries) < 1000:
            try:
                line = input()
            except EOFError:
                break
            if line is None:
                break
            stripped = line.strip()
            if stripped == "":
                break
            entries.append(stripped)
        normalized = {e.lower() for e in entries if EMAIL_REGEX.fullmatch(e.strip())}
        self.watched_emails = normalized
        if normalized:
            print(f"Loaded {len(normalized)} watched emails.")

    async def _init_outputs(self) -> None:
        self._csv_out_file = open(self.output_csv, "w", newline="", encoding="utf-8")
        self._csv_out_writer = csv.writer(self._csv_out_file)
        self._csv_out_writer.writerow(["domain", "email", "source_url", "found_at"])

        self._csv_match_file = open(self.watched_matches_csv, "w", newline="", encoding="utf-8")
        self._csv_match_writer = csv.writer(self._csv_match_file)
        self._csv_match_writer.writerow(["domain", "email", "source_url", "found_at"])

    async def _close_outputs(self) -> None:
        if self._csv_out_file:
            self._csv_out_file.flush()
            self._csv_out_file.close()
            self._csv_out_file = None
        if self._csv_match_file:
            self._csv_match_file.flush()
            self._csv_match_file.close()
            self._csv_match_file = None

    async def run(self) -> None:
        self.load_input_domains()
        self.prompt_watched_emails()
        await self._init_outputs()

        timeout = aiohttp.ClientTimeout(total=self.timeout_total)
        connector = aiohttp.TCPConnector(ssl=False, limit=0, limit_per_host=0)
        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            proxy_pool = ProxyPool(session) if self.use_proxies else None

            if proxy_pool is not None:
                print("Fetching and testing free proxies...")
                await proxy_pool.fetch_free_proxies()
                print(f"Working proxies loaded: {await proxy_pool.size()}")

            global_semaphore = asyncio.Semaphore(self.global_concurrency)
            for d in self.domains:
                base = canonical_domain(d)
                self.domain_semaphores[base] = asyncio.Semaphore(self.per_domain_concurrency)

            for start_url in self.domains:
                base = canonical_domain(start_url)
                for seed in self._seed_urls(start_url):
                    self.domain_to_queue[base].append(seed)

            tasks = []
            for domain in list(self.domain_to_queue.keys()):
                tasks.append(asyncio.create_task(self._crawl_domain(domain, session, proxy_pool, global_semaphore)))

            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    asyncio.get_event_loop().add_signal_handler(sig, lambda: self._cancel_all(tasks))
                except NotImplementedError:
                    pass

            await asyncio.gather(*tasks, return_exceptions=True)

        await self._close_outputs()
        print(f"Done. Emails written: {self.results_written}, Watched matches: {self.matches_written}")

    def _cancel_all(self, tasks: List[asyncio.Task]) -> None:
        for t in tasks:
            if not t.done():
                t.cancel()

    def _seed_urls(self, base_url: str) -> List[str]:
        base_url = normalize_url(base_url)
        if not base_url.endswith("/"):
            base_url = base_url + "/"
        candidates = [
            base_url,
            urljoin(base_url, "contact"),
            urljoin(base_url, "contact/"),
            urljoin(base_url, "about"),
            urljoin(base_url, "about/"),
            urljoin(base_url, "support"),
            urljoin(base_url, "help"),
            urljoin(base_url, "sitemap.xml"),
        ]
        uniq: List[str] = []
        seen: Set[str] = set()
        for u in candidates:
            n = normalize_url(u)
            if n not in seen:
                uniq.append(n)
                seen.add(n)
        return uniq

    async def _crawl_domain(
        self,
        base_domain: str,
        session: aiohttp.ClientSession,
        proxy_pool: Optional[ProxyPool],
        global_semaphore: asyncio.Semaphore,
    ) -> None:
        queue = self.domain_to_queue[base_domain]
        processed = 0
        while queue and processed < self.max_pages_per_domain:
            url = queue.popleft()
            if not is_probably_html(url):
                continue
            if self.sqlite_store and self.sqlite_store.is_visited(url):
                continue
            if url in self.visited:
                continue

            self.visited.add(url)
            processed += 1
            try:
                await self._fetch_and_extract(url, base_domain, session, proxy_pool, global_semaphore)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"[ERROR] {base_domain} fetch failed: {url} -> {e}")

    async def _fetch_and_extract(
        self,
        url: str,
        base_domain: str,
        session: aiohttp.ClientSession,
        proxy_pool: Optional[ProxyPool],
        global_semaphore: asyncio.Semaphore,
    ) -> None:
        per_domain_semaphore = self.domain_semaphores[base_domain]
        delay = random.uniform(self.delay_min, self.delay_max)
        await asyncio.sleep(delay)

        headers = {"User-Agent": random.choice(DEFAULT_USER_AGENTS)}
        proxy_used: Optional[str] = None

        async with global_semaphore:
            async with per_domain_semaphore:
                for attempt in range(2):
                    proxy_to_use = None
                    if proxy_pool is not None:
                        proxy_to_use = await proxy_pool.get_proxy()

                    try:
                        async with session.get(
                            url,
                            headers=headers,
                            proxy=(f"http://{proxy_to_use}" if proxy_to_use else None),
                            allow_redirects=True,
                        ) as resp:
                            proxy_used = proxy_to_use
                            if resp.status >= 400:
                                if proxy_pool and proxy_to_use:
                                    await proxy_pool.ban(proxy_to_use)
                                raise aiohttp.ClientError(f"HTTP {resp.status}")
                            ctype = resp.headers.get("Content-Type", "").lower()
                            if "text/html" not in ctype and "application/xhtml" not in ctype:
                                if url.endswith("sitemap.xml") and ("xml" in ctype or url.endswith(".xml")):
                                    text = await resp.text(errors="ignore")
                                    await self._handle_sitemap(url, text, base_domain)
                                    return
                                return
                            html = await resp.text(errors="ignore")
                            await self._handle_html(url, html, base_domain)
                            print(f"[OK] {base_domain} | {url} | proxy={proxy_used}")
                            return
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        print(f"[WARN] fetch error {url} via {proxy_to_use}: {e}")
                        if proxy_pool and proxy_to_use:
                            await proxy_pool.ban(proxy_to_use)
                        continue
        if self.sqlite_store:
            self.sqlite_store.mark_visited(url)

    async def _handle_sitemap(self, url: str, xml_text: str, base_domain: str) -> None:
        locs = re.findall(r"<loc>(.*?)</loc>", xml_text, flags=re.IGNORECASE)
        candidates: List[str] = []
        for loc in locs:
            absu = ensure_absolute_url(url, loc)
            if not absu:
                continue
            absu = normalize_url(absu)
            if canonical_domain(absu) == base_domain and is_probably_html(absu):
                candidates.append(absu)
        for link in prioritize_links(candidates)[: self.max_links_to_follow]:
            if link not in self.visited and not (self.sqlite_store and self.sqlite_store.is_visited(link)):
                self.domain_to_queue[base_domain].append(link)

    async def _handle_html(self, url: str, html: str, base_domain: str) -> None:
        if self.sqlite_store:
            self.sqlite_store.mark_visited(url)

        soup = BeautifulSoup(html, "html.parser")

        mails_from_mailto: Set[str] = set()
        phones_from_tel: Set[str] = set()
        socials: Set[str] = set()

        for a in soup.find_all("a"):
            href = a.get("href")
            if not href:
                continue
            h = href.strip()
            if h.lower().startswith("mailto:"):
                email = h.split(":", 1)[1].split("?")[0].strip()
                if EMAIL_REGEX.fullmatch(email):
                    mails_from_mailto.add(email)
            elif h.lower().startswith("tel:"):
                phones_from_tel.add(h.split(":", 1)[1])
            else:
                parsed = urlparse(h)
                netloc = parsed.netloc.lower()
                if any(sd in netloc for sd in SOCIAL_DOMAINS):
                    absu = ensure_absolute_url(url, h)
                    if absu:
                        socials.add(absu)

        emails_from_jsonld: Set[str] = set()
        for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
            try:
                data = json.loads(script.string or "{}")
                emails_from_jsonld.update(self._extract_emails_from_object(data))
            except Exception:
                continue

        text = soup.get_text(" ", strip=True)
        emails_text = set(EMAIL_REGEX.findall(text))
        for m in OBFUSCATED_EMAIL_REGEX.finditer(text):
            local, domain_part, tld = m.groups()
            email = f"{local}@{domain_part}.{tld}"
            if EMAIL_REGEX.fullmatch(email):
                emails_text.add(email)

        all_emails: Set[str] = set()
        all_emails.update(mails_from_mailto)
        all_emails.update(emails_from_jsonld)
        all_emails.update(emails_text)

        for email in sorted(all_emails):
            result = ScrapeResult(domain=base_domain, email=email.lower(), source_url=url, found_at=now_iso())
            self._write_result(result)
            if self.watched_emails and email.lower() in self.watched_emails:
                self._write_match(result)

        links: List[str] = []
        for a in soup.find_all("a"):
            href = a.get("href")
            absu = ensure_absolute_url(url, href) if href else None
            if not absu:
                continue
            absu = normalize_url(absu)
            if canonical_domain(absu) != base_domain:
                continue
            if not is_probably_html(absu):
                continue
            links.append(absu)

        for link in prioritize_links(links)[: self.max_links_to_follow]:
            if link not in self.visited and not (self.sqlite_store and self.sqlite_store.is_visited(link)):
                self.domain_to_queue[base_domain].append(link)

    def _extract_emails_from_object(self, obj: Any) -> Set[str]:
        found: Set[str] = set()
        try:
            if isinstance(obj, dict):
                for _k, v in obj.items():
                    if isinstance(v, (dict, list)):
                        found.update(self._extract_emails_from_object(v))
                    else:
                        if isinstance(v, str):
                            found.update(EMAIL_REGEX.findall(v))
            elif isinstance(obj, list):
                for item in obj:
                    found.update(self._extract_emails_from_object(item))
        except Exception:
            pass
        return found

    def _write_result(self, result: ScrapeResult) -> None:
        if self._csv_out_writer is None:
            return
        self._csv_out_writer.writerow([result.domain, result.email, result.source_url, result.found_at])
        self.results_written += 1
        if self.sqlite_store:
            self.sqlite_store.store_email(result)

    def _write_match(self, result: ScrapeResult) -> None:
        if self._csv_match_writer is None:
            return
        self._csv_match_writer.writerow([result.domain, result.email, result.source_url, result.found_at])
        self.matches_written += 1


def parse_args(argv: List[str]) -> Dict[str, Any]:
    options: Dict[str, Any] = {
        "--input": None,
        "--out": DEFAULT_OUTPUT_CSV,
        "--watched-out": DEFAULT_WATCHED_MATCHES_CSV,
        "--global-concurrency": 50,
        "--per-domain": 3,
        "--max-pages": 50,
        "--max-links": 100,
        "--delay-min": 0.5,
        "--delay-max": 2.5,
        "--timeout": 25.0,
        "--no-proxies": False,
        "--no-sqlite": False,
        "--interactive": False,
        "--sqlite": DEFAULT_SQLITE_DB,
    }
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("--input", "-i"):
            options["--input"] = argv[i + 1]
            i += 2
        elif a in ("--out", "-o"):
            options["--out"] = argv[i + 1]
            i += 2
        elif a == "--watched-out":
            options["--watched-out"] = argv[i + 1]
            i += 2
        elif a == "--global-concurrency":
            options["--global-concurrency"] = int(argv[i + 1])
            i += 2
        elif a == "--per-domain":
            options["--per-domain"] = int(argv[i + 1])
            i += 2
        elif a == "--max-pages":
            options["--max-pages"] = int(argv[i + 1])
            i += 2
        elif a == "--max-links":
            options["--max-links"] = int(argv[i + 1])
            i += 2
        elif a == "--delay-min":
            options["--delay-min"] = float(argv[i + 1])
            i += 2
        elif a == "--delay-max":
            options["--delay-max"] = float(argv[i + 1])
            i += 2
        elif a == "--timeout":
            options["--timeout"] = float(argv[i + 1])
            i += 2
        elif a == "--no-proxies":
            options["--no-proxies"] = True
            i += 1
        elif a == "--no-sqlite":
            options["--no-sqlite"] = True
            i += 1
        elif a == "--interactive":
            options["--interactive"] = True
            i += 1
        elif a == "--sqlite":
            options["--sqlite"] = argv[i + 1]
            i += 2
        else:
            print(f"Unrecognized argument: {a}")
            i += 1
    return options


def main() -> None:
    if sys.platform.startswith("win"):
        try:
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        except Exception:
            pass

    opts = parse_args(sys.argv[1:])
    input_csv = opts.get("--input")
    if not input_csv:
        print("Usage: python email_scraper.py --input websites.csv [--interactive] [other options]")
        sys.exit(1)

    scraper = EmailScraper(
        input_csv=input_csv,
        output_csv=opts.get("--out", DEFAULT_OUTPUT_CSV),
        watched_matches_csv=opts.get("--watched-out", DEFAULT_WATCHED_MATCHES_CSV),
        use_proxies=not opts.get("--no-proxies", False),
        global_concurrency=int(opts.get("--global-concurrency", 50)),
        per_domain_concurrency=int(opts.get("--per-domain", 3)),
        max_pages_per_domain=int(opts.get("--max-pages", 50)),
        max_links_to_follow=int(opts.get("--max-links", 100)),
        delay_min=float(opts.get("--delay-min", 0.5)),
        delay_max=float(opts.get("--delay-max", 2.5)),
        timeout_total=float(opts.get("--timeout", 25.0)),
        enable_sqlite=not opts.get("--no-sqlite", False),
        sqlite_path=str(opts.get("--sqlite", DEFAULT_SQLITE_DB)),
        interactive_watched=bool(opts.get("--interactive", False)),
    )

    try:
        asyncio.run(scraper.run())
    except KeyboardInterrupt:
        print("Interrupted by user.")


if __name__ == "__main__":
    main()