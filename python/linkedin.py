
import base64
import re
import time
import requests
import pandas as pd

from bs4 import BeautifulSoup
from urllib.parse import urlparse, parse_qs, unquote

# ---------------- CONFIGURATION ----------------

KEYWORDS = [
    '"AWS Data Engineer" hiring',
    '"AWS Data Engineer" opening',
    '"Data Engineer" recruiter email',
    '"Data Engineer" hiring email',
    '"Python Spark Developer" hiring',
]

MAX_RESULTS_PER_QUERY = 20
OUTPUT_FILE = "linkedin_posts_with_emails.csv"
DELAY_SECONDS = 2

EMAIL_PATTERN = re.compile(
    r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/130.0.0.0 Safari/537.36"
    )
}

session = requests.Session()
session.headers.update(HEADERS)


# ---------------- EMAIL EXTRACTION ----------------

def extract_emails(text):
    """Extract email addresses from visible text."""
    return sorted({
        email.rstrip(".,;:")
        for email in EMAIL_PATTERN.findall(text or "")
    })


# ---------------- URL RESOLUTION ----------------

def resolve_bing_url(url):
    """Resolve Bing redirect URLs to their destination."""
    parsed = urlparse(url)

    if (
        parsed.hostname
        and parsed.hostname.endswith("bing.com")
        and parsed.path == "/ck/a"
    ):
        params = parse_qs(parsed.query)
        target = params.get("u", [""])[0]

        # Bing sometimes encodes the destination as base64.
        if target.startswith("a1"):
            try:
                encoded = target[2:]
                encoded += "=" * (-len(encoded) % 4)

                target = base64.urlsafe_b64decode(
                    encoded
                ).decode("utf-8")
            except Exception:
                return url

        if target.startswith("http://") or target.startswith("https://"):
            return unquote(target)

    return url


def is_linkedin_post(url):
    """Accept LinkedIn post URLs only."""
    parsed = urlparse(url)

    return (
        parsed.scheme in ("http", "https")
        and parsed.hostname in (
            "linkedin.com",
            "www.linkedin.com",
        )
        and "/posts/" in parsed.path
    )


# ---------------- PUBLIC SEARCH ----------------


def search_posts(keyword):
    import re
    from urllib.parse import urlparse, parse_qs, unquote

    queries = [
        f'site:linkedin.com/posts "{keyword}"',
        f'site:linkedin.com/posts "{keyword}" India',
        f'site:linkedin.com/feed/update "{keyword}"',
    ]

    posts = []
    seen = set()

    for query in queries:
        try:
            response = session.get(
                "https://www.bing.com/search",
                params={"q": query, "count": 20},
                timeout=25,
            )
            response.raise_for_status()
        except requests.RequestException as exc:
            print(f"Search error: {exc}")
            continue

        soup = BeautifulSoup(response.text, "html.parser")

        # Inspect search result headings and their links.
        for heading in soup.select("h2"):
            link = heading.find("a", href=True)
            if not link:
                continue

            raw_url = link["href"]
            parsed = urlparse(raw_url)

            # Decode Bing's redirect target.
            if parsed.netloc.endswith("bing.com"):
                target = parse_qs(parsed.query).get("u", [""])[0]
                if target.startswith("a1"):
                    import base64
                    try:
                        target = base64.urlsafe_b64decode(
                            target[2:] + "=" * (-len(target[2:]) % 4)
                        ).decode("utf-8")
                    except Exception:
                        pass

                if target.startswith("http"):
                    raw_url = unquote(target)

            print("SEARCH RESULT:", heading.get_text(" ", strip=True))
            print("URL:", raw_url)

            parsed = urlparse(raw_url)
            host = (parsed.hostname or "").lower()

            if host not in ("linkedin.com", "www.linkedin.com"):
                continue

            if not re.search(r"/(posts/|feed/update/)", parsed.path):
                continue

            if raw_url in seen:
                continue
            seen.add(raw_url)

            container = heading.find_parent("li") or heading.parent

            posts.append({
                "post_url": raw_url,
                "title": heading.get_text(" ", strip=True),
                "snippet": container.get_text(" ", strip=True),
            })

    return posts
    """
    Search Bing's public index.
    No LinkedIn login or browser session is used.
    """
    queries = [
        f'site:linkedin.com/posts/ {keyword}',
        f'site:linkedin.com/posts/ {keyword} email',
        f'site:linkedin.com/posts/ {keyword} recruiter',
    ]

    posts = []
    seen_urls = set()

    for query in queries:
        print(f"  Query: {query}")

        try:
            response = session.get(
                "https://www.bing.com/search",
                params={
                    "q": query,
                    "count": MAX_RESULTS_PER_QUERY,
                },
                timeout=25,
            )
            response.raise_for_status()

        except requests.RequestException as exc:
            print(f"  Search request failed: {exc}")
            continue

        soup = BeautifulSoup(response.text, "html.parser")

        # Bing's markup can vary, so inspect all headings.
        for heading in soup.select("h2"):
            link = heading.find("a", href=True)

            if not link:
                continue

            post_url = resolve_bing_url(link["href"])

            if not is_linkedin_post(post_url):
                continue

            container = heading.find_parent("li")

            if container is None:
                container = heading.parent

            snippet = container.get_text(" ", strip=True)

            if post_url in seen_urls:
                continue

            seen_urls.add(post_url)

            posts.append({
                "post_url": post_url,
                "title": heading.get_text(" ", strip=True),
                "snippet": snippet,
            })

        time.sleep(DELAY_SECONDS)

    return posts


# ---------------- PROCESS POSTS ----------------

def collect_posts():
    results = []
    seen_urls = set()

    for keyword in KEYWORDS:
        print(f"\nSearching: {keyword}")

        posts = search_posts(keyword)
        print(f"  LinkedIn posts found: {len(posts)}")

        for post in posts:
            post_url = post["post_url"]

            if post_url in seen_urls:
                continue

            seen_urls.add(post_url)

            # Search-engine snippets only; no login is used.
            visible_text = (
                post["title"] + " " + post["snippet"]
            )

            emails = extract_emails(visible_text)

            if not emails:
                continue

            results.append({
                "keyword": keyword,
                "post_title": post["title"],
                "post_text": post["snippet"],
                "emails": ", ".join(emails),
                "post_url": post_url,
            })

            print(f"  Email found: {', '.join(emails)}")
            print(f"  Post: {post_url}")

    return results


# ---------------- SAVE CSV ----------------

def main():
    columns = [
        "keyword",
        "post_title",
        "post_text",
        "emails",
        "post_url",
    ]

    results = collect_posts()

    df = pd.DataFrame(results, columns=columns)

    df.to_csv(
        OUTPUT_FILE,
        index=False,
        encoding="utf-8-sig",
    )

    print("\n" + "=" * 50)
    print(f"Matching posts with emails: {len(df)}")
    print(f"Unique post URLs checked: {len(results)}")
    print(f"Output file: {OUTPUT_FILE}")
    print("=" * 50)

    if df.empty:
        print(
            "No matching emails were found in the indexed snippets. "
            "This does not mean no relevant LinkedIn posts exist."
        )


if __name__ == "__main__":
    main()