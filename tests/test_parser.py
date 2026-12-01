import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark" / "common"))
from log_parser import parse_line

GOOD = ('203.0.113.10 - - [22/Jan/2019:03:56:14 +0330] "GET /product/1 HTTP/1.1" '
        '200 30577 "-" "Mozilla/5.0 (compatible; AhrefsBot/6.1)"')


def test_normal_line():
    r = parse_line(GOOD)
    assert r["ip"] == "203.0.113.10"
    assert r["method"] == "GET"
    assert r["status"] == 200
    assert r["bytes"] == 30577
    assert r["referrer"] is None
    assert r["ts"].year == 2019


def test_dash_bytes_become_zero():
    assert parse_line(GOOD.replace("30577", "-"))["bytes"] == 0


def test_malformed_line_returns_none():
    assert parse_line('1.2.3.4 - - [22/Jan/2019:03:58:44 +0330] "-" 400 0 "-" "-"') is None