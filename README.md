Ultimate Async Email Scraper

Features
- Async crawling (aiohttp) with global and per-domain concurrency limits
- Prioritizes contact/about/sitemap pages and performs controlled BFS
- Skips non-HTML assets, rotates User-Agents, random delays
- Integrated free ProxyPool (fetch, test, rotate, ban) — no external tools
- Extracts emails (regex, mailto, JSON-LD, obfuscations), plus phones/social links
- CSV outputs: emails_out.csv and watched_matches.csv
- Optional SQLite (crawler.db) for dedupe/resume
- Interactive watched-email input (paste up to 1000 emails)

Setup
1) Python 3.10+ is recommended.
2) Install dependencies:
   - Linux/macOS:
     - python -m venv .venv && source .venv/bin/activate
     - pip install -r requirements.txt
   - Windows 10/11 (PowerShell):
     - python -m venv .venv
     - .\.venv\Scripts\Activate.ps1
     - pip install -r requirements.txt

Input
- Prepare a CSV file `websites.csv` with one domain or URL per line.
- Example lines:
  - example.com
  - https://example.org

Run
- Basic:
  - python email_scraper.py --input websites.csv
- With interactive watched emails (paste up to 1000 emails, newline-separated):
  - python email_scraper.py --input websites.csv --interactive
- Useful options:
  - --out emails_out.csv (default: emails_out.csv)
  - --watched-out watched_matches.csv (default: watched_matches.csv)
  - --global-concurrency 50 (default 50)
  - --per-domain 3 (default 3)
  - --max-pages 50 (pages per domain)
  - --max-links 100 (links per page to enqueue)
  - --delay-min 0.5 --delay-max 2.5 (randomized request delays)
  - --timeout 25.0 (per-request total timeout seconds)
  - --no-proxies (disable proxy usage)
  - --no-sqlite (disable SQLite resume/dedupe)
  - --sqlite crawler.db (custom SQLite path)

Outputs
- emails_out.csv: domain,email,source_url,found_at
- watched_matches.csv: domain,email,source_url,found_at (only those in your pasted list)
- Optionally, a SQLite database `crawler.db` is created for dedupe/resume.

Windows Quick-Start (.bat)
1) Double-click `run_scraper.bat` or run from Command Prompt:
   - run_scraper.bat websites.csv
2) The script will:
   - Create a virtual environment `.venv`
   - Install requirements
   - Run the scraper with your input

Notes
- The scraper fetches a set of free proxies and tests them; availability varies. You can disable proxies with `--no-proxies`.
- The tool politely randomizes delays and rotates User-Agents to reduce blocking.
- The crawler is best-effort; it skips non-HTML and handles common failures gracefully.