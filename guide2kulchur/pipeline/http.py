"""Paced persistent HTTP; challenges stop a run rather than blacklist records."""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import time
from urllib.parse import urljoin, urlparse

import aiohttp
from bs4 import BeautifulSoup

from guide2kulchur.engineer.recruits import HouseOfWisdom, Dante, FalseBardiya
from guide2kulchur.engineer.simpullers import _parse_sim_books_page, _parse_sim_authors_page
from guide2kulchur.privateer.recruits import default_headers


# Per-kind minimum wait before resuming after a challenge. Book pages stayed challenged
# for 15-25+ minutes in Nov 2026 trials; authors/users were never challenged. CLI-overridable.
DEFAULT_CHALLENGE_COOLDOWN = {'book': 3600, 'author': 900, 'user': 900}
# Response metadata that helps distinguish edge/WAF/origin behavior. No cookie values.
DIAGNOSTIC_HEADERS = ('server', 'via', 'x-cache', 'x-amz-cf-pop', 'age', 'cache-control',
                      'content-type', 'x-amzn-waf-action', 'retry-after')


def response_diagnostics(response):
    """Sanitized response metadata: selected headers and Set-Cookie NAMES only."""
    headers = getattr(response, 'headers', None) or {}
    lowered = {str(key).lower(): value for key, value in headers.items()}
    cookies = getattr(response, 'cookies', None)
    url = getattr(response, 'url', None)
    return {
        'status': getattr(response, 'status', None),
        'path': urlparse(str(url)).path if url else None,
        'redirects': len(getattr(response, 'history', None) or ()),
        'headers': {name: lowered[name] for name in DIAGNOSTIC_HEADERS if name in lowered},
        'set_cookie_names': sorted(cookies.keys()) if cookies else [],
    }


@dataclass
class ResponseError(Exception):
    status: int
    blocked: bool = False
    retry_after: str | None = None
    diagnostics: dict | None = field(default=None, compare=False)

    def __str__(self):
        return f'HTTP {self.status}' + (' challenge/access restriction/rate limit; stop and review before resuming' if self.blocked else '')

    @property
    def missing(self):
        return self.status in (404, 410) and not self.blocked

    @property
    def cooldown(self):
        try:
            return max(60, float(self.retry_after or 60))
        except ValueError:
            try:
                return max(60, (parsedate_to_datetime(self.retry_after) - datetime.now(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                return 60


def check_response(status, headers, text, url=None):
    gated = url is not None and urlparse(str(url)).path.rstrip('/') in ('/user/new', '/user/sign_in')
    blocked = (gated or status in (202, 403, 429)
               or headers.get('x-amzn-waf-action', '').lower() == 'challenge'
               or 'AwsWafIntegration' in text or 'token.awswaf.com' in text)
    if status != 200 or blocked:
        raise ResponseError(status, blocked, headers.get('Retry-After'))


class CheckedSession:
    """Per-item proxy: preserve HTTP errors swallowed/wrapped by legacy loaders."""
    def __init__(self, client):
        self.client = client
        self.error = None

    @asynccontextmanager
    async def get(self, url, **kwargs):
        # Legacy loaders pass their own headers; the session's fixed profile always wins.
        kwargs.pop('headers', None)
        kwargs.pop('timeout', None)
        try:
            await self.client.pace()
        except ResponseError as exc:
            self.error = exc
            raise
        async with self.client.session.get(url, **kwargs) as response:
            text = await response.text(errors='replace')
            self.client.last_diagnostics = response_diagnostics(response)
            try:
                check_response(response.status, response.headers, text, getattr(response, 'url', None))
            except ResponseError as exc:
                exc.diagnostics = self.client.last_diagnostics
                self.error = exc
                if exc.blocked:
                    self.client.blocked = exc
                raise
            self.client.last_ok_diagnostics = self.client.last_diagnostics
            yield response


class Client:
    def __init__(self, *, concurrency=1, delay=5, timeout=30, user_agent=None, trace_configs=None, slack=0.0):
        # slack > 0 schedules each slot from the previous *scheduled* slot, so event-loop lateness does
        # not lower the rate; the average stays <= 1/delay and no gap is shorter than (1 - slack) * delay.
        if not 0 <= slack < 1:
            raise ValueError('slack must be in [0, 1)')
        self.concurrency, self.delay, self.timeout, self.slack = concurrency, delay, timeout, slack
        self.trace_configs = list(trace_configs or [])
        # One fixed profile for every run and request (G2K_USER_AGENT or --user-agent overrides).
        self.headers = default_headers(user_agent)
        self.blocked = None
        self.last_diagnostics = self.last_ok_diagnostics = None
        self.lock = asyncio.Lock()
        self.next_request = 0
        self.not_before = 0

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(
            headers=self.headers, timeout=aiohttp.ClientTimeout(total=self.timeout),
            connector=aiohttp.TCPConnector(limit=self.concurrency, limit_per_host=self.concurrency),
            trace_configs=self.trace_configs,
        )
        return self

    async def __aexit__(self, *exc):
        await self.session.close()

    async def pace(self):
        async with self.lock:
            if self.blocked:
                raise self.blocked
            # Re-check after sleeping: hold() may have extended the pause meanwhile.
            while (wait := max(self.next_request, self.not_before) - time.monotonic()) > 0:
                await asyncio.sleep(wait)
            # A response from another in-flight request may have blocked the run.
            if self.blocked:
                raise self.blocked
            now = time.monotonic()
            if self.slack and self.next_request > self.not_before and now - self.next_request < self.delay:
                self.next_request = max(self.next_request + self.delay, now + self.delay * (1 - self.slack))
            else:   # strict spacing: after idle time, after a hold(), and when slack is 0
                self.next_request = now + self.delay

    def hold(self, seconds):
        """Pause every future request for `seconds` (e.g. between batches) without draining workers."""
        self.not_before = max(self.not_before, time.monotonic() + seconds)

    async def get_page(self, url, *, max_redirects=3):
        """Paced GET -> (text, sanitized diagnostics); raises ResponseError like fetch().

        Redirects are followed by hand so every hop (e.g. /user/show/1 -> /user/show/1-slug)
        passes through pace(): the configured delay then bounds the true request rate.
        """
        for hop in range(max_redirects + 1):
            await self.pace()
            async with self.session.get(url, allow_redirects=False) as response:
                location = response.headers.get('Location')
                if response.status in (301, 302, 303, 307, 308) and location:
                    target = urljoin(str(response.url), location)
                    if urlparse(target).hostname not in ('www.goodreads.com', 'goodreads.com'):
                        raise ValueError('Redirected off Goodreads')
                    url = target
                    continue
                text = await response.text(errors='replace')
                diagnostics = {**response_diagnostics(response), 'redirects': hop}
                self.last_diagnostics = diagnostics
                try:
                    check_response(response.status, response.headers, text, getattr(response, 'url', None))
                except ResponseError as exc:
                    exc.diagnostics = diagnostics
                    if exc.blocked:
                        self.blocked = exc
                    raise
                self.last_ok_diagnostics = diagnostics
                return text, diagnostics
        raise ResponseError(310)   # too many redirects: visible, not a missing record

    async def fetch(self, kind, identifier, *, similar=False):
        proxy = CheckedSession(self)
        if similar:
            url = f'https://www.goodreads.com/{kind}/similar/{identifier}'
            async with proxy.get(url) as response:
                text = await response.text()
            heading = BeautifulSoup(text, 'lxml').find('h1')
            expected = 'readers who enjoyed' if kind == 'book' else 'members who read books by'
            if heading is None or heading.get_text(' ', strip=True).lower() != expected:
                raise ValueError('Unrecognized recommendation page; refusing to store an empty list')
            parser = _parse_sim_books_page if kind == 'book' else _parse_sim_authors_page
            values = parser(text)
            if any(not isinstance(value, str) or not value.isascii() or not value.isdigit() for value in values):
                raise ValueError('Invalid recommendation IDs')
            return values
        scraper = {'book': HouseOfWisdom, 'author': Dante, 'user': FalseBardiya}[kind]()
        try:
            await scraper.load_it_async(session=proxy, item_id=identifier, see_progress=False)
            data = scraper.get_all_data()
        except Exception:
            if proxy.error:
                raise proxy.error from None
            raise
        required = {'book': ('id', 'title', 'author'), 'author': ('author_id', 'author_name'),
                    'user': ('user_id', 'user_name')}[kind]
        if any(not data.get(key) for key in required):
            raise ValueError('Parser returned missing required fields')
        if data[required[0]] != identifier:
            raise ValueError('Parsed ID does not match requested ID')
        return data
