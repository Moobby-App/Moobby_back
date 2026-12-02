"""Source-post identity, deliberately separate from cross-post event correlation."""
import re
from urllib.parse import urlsplit, urlunsplit
from uuid import NAMESPACE_URL, uuid5


def canonical_post_url(url: str) -> str:
    value = urlsplit(url)
    if value.scheme != 'https' or not value.hostname or value.username or value.password:
        raise ValueError('source URL must be public HTTPS')
    if value.hostname.lower() in {'x.com', 'www.x.com', 'twitter.com',
                                  'www.twitter.com', 'mobile.twitter.com', 'm.twitter.com'}:
        match = re.fullmatch(r'/(?:[^/]+/status|i/web/status|i/status)/(\d+)(?:/.*)?',
                             value.path, flags=re.IGNORECASE)
        if not match:
            raise ValueError('X source URL must identify a post')
        return 'https://x.com/i/status/' + match.group(1)
    # Preserve generic query/path semantics: do not accidentally merge distinct pages.
    return urlunsplit((value.scheme, value.netloc, value.path, value.query, ''))


def source_event_id(url: str):
    return uuid5(NAMESPACE_URL, 'mooby-source-event-v1:' + canonical_post_url(url))
