import ssl
from http.client import HTTPConnection as _HTTPConnection
from typing import Any, List, Optional, Tuple


class HTTPConnection(_HTTPConnection):
    default_socket_options: List[Tuple[int, int, int]]


class HTTPSConnection(HTTPConnection):
    sock: Optional[ssl.SSLSocket]


def create_urllib3_context(ssl_version: Optional[int] = None, cert_reqs: Optional[int] = None,
                           options: Optional[int] = None, ciphers: Optional[str] = None,
                           **kwargs: Any) -> ssl.SSLContext: ...
