import re
from datetime import datetime

LOG_RE = re.compile(
    r'^(?P<ip>\S+) \S+ \S+ \[(?P<ts>[^\]]+)\] '
    r'"(?P<method>\S+) (?P<url>.*?) (?P<protocol>HTTP/[\d.]+)" '
    r'(?P<status>\d{3}) (?P<bytes>\S+) '
    r'"(?P<referrer>.*?)" "(?P<user_agent>.*?)"'
)


def parse_line(line):
    m = LOG_RE.match(line)
    if not m:
        return None
    d = m.groupdict()
    d["ts"] = datetime.strptime(d["ts"], "%d/%b/%Y:%H:%M:%S %z")
    d["status"] = int(d["status"])
    d["bytes"] = 0 if d["bytes"] == "-" else int(d["bytes"])
    if d["referrer"] == "-":
        d["referrer"] = None
    return d