"""Who may call Abaco from a browser, and who says so.

Every Tapis deployment puts Abaco behind the site's nginx, and that proxy already
adds the CORS headers — `Access-Control-Allow-Origin: *` on every answer. Abaco
also called `CORS(app)` on each of its four Flask apps, so a response carried the
header twice:

    access-control-allow-origin: http://localhost:3000   (flask_cors, echoing)
    access-control-allow-origin: *                       (the site's nginx)

CORS allows exactly one value, so a browser rejects the whole response. Measured
on tacc.tapis.io 2026-12-03: a `fetch` of /v3/actors from a page on another origin
fails outright, while /v3/systems, /v3/pods and /v3/jobs — none of which set the
header themselves — succeed. Abaco was the only Tapis service doing this, which
made it the only one a browser could not call cross-origin.

So the headers are off by default now: the proxy in front owns them. A deployment
that serves Abaco with no such proxy (a laptop, a compose stack, a direct port)
turns them back on by listing the origins it will answer:

    "cors_origins": ["*"]                        any origin
    "cors_origins": ["http://localhost:3000"]    just that one

An empty list, the default, installs nothing at all — not a permissive flask_cors,
not a restrictive one — so the proxy's header is the only one the browser sees.
"""
from tapisservice.config import conf
from tapisservice.logs import get_logger

logger = get_logger(__name__)


def parse_cors_origins(value):
    """The cors_origins config -> a tuple of origins, empty when CORS is ours to leave alone.

    Rejects anything that is not a list of non-empty strings, so a deployment that
    means to open Abaco up finds out at startup rather than from a browser later.
    """
    if value is None:
        return ()
    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        raise ValueError(
            f'cors_origins config must be a list of origin strings (["*"], or '
            f'["https://example.org"]); got {type(value).__name__}: {value!r}'
        )
    out = []
    for entry in value:
        if not isinstance(entry, str) or not entry.strip():
            raise ValueError(f'cors_origins entries must be non-empty strings; got {entry!r}')
        out.append(entry.strip())
    return tuple(out)


def add_cors(app):
    """Install flask_cors on `app` only when cors_origins lists something.

    Called by each API module in place of the old unconditional CORS(app). With no
    cors_origins the app gains nothing, which is what a deployment behind the site's
    nginx wants: one set of CORS headers, added by the proxy.
    """
    origins = parse_cors_origins(conf.get('cors_origins'))
    if not origins:
        return None
    from flask_cors import CORS   # only needed when a deployment asks for it

    logger.info(f'Adding CORS headers for origins: {list(origins)}. Make sure nothing in front of '
                f'Abaco adds them too: two Access-Control-Allow-Origin values fail in the browser.')
    return CORS(app, origins=list(origins))
