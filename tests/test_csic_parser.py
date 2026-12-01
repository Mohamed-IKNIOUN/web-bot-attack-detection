import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark" / "common"))
from csic_parser import SILVER_COLUMNS, load_csic, parse_row

HEADER = (",Method,User-Agent,Pragma,Cache-Control,Accept,Accept-encoding,"
          "Accept-charset,language,host,cookie,content-type,connection,"
          "lenght,content,classification,URL")

NORMAL_GET = ("Normal,GET,Mozilla/5.0,no-cache,no-cache,text/html,gzip,utf-8,en,"
              "localhost:8080,JSESSIONID=1,,close,,,0,"
              "http://localhost:8080/tienda1/index.jsp HTTP/1.1")

ATTACK_POST = ('Anomalous,POST,Mozilla/5.0,no-cache,no-cache,text/html,gzip,utf-8,en,'
               'localhost:8080,JSESSIONID=2,application/x-www-form-urlencoded,close,68.0,'
               '"login=admin\' OR 1=1;--&pwd=x",1,'
               'http://localhost:8080/tienda1/login.jsp HTTP/1.1')


def write_csv(tmp_path, *lines):
    p = tmp_path / "csic.csv"
    p.write_text("\n".join((HEADER,) + lines) + "\n", encoding="utf-8")
    return p


def test_columns_and_labels(tmp_path):
    recs = load_csic(write_csv(tmp_path, NORMAL_GET, ATTACK_POST))
    assert len(recs) == 2
    for r in recs:
        assert list(r.keys()) == SILVER_COLUMNS
    assert [r["label"] for r in recs] == [0, 1]


def test_get_without_body_has_nulls(tmp_path):
    r = load_csic(write_csv(tmp_path, NORMAL_GET))[0]
    assert r["method"] == "GET"
    assert r["body"] is None
    assert r["content_type"] is None
    assert r["content_length"] is None


def test_post_body_and_length(tmp_path):
    r = load_csic(write_csv(tmp_path, ATTACK_POST))[0]
    assert r["method"] == "POST"
    assert "OR 1=1" in r["body"]
    assert r["content_length"] == 68   # "68.0" becomes int 68


def test_row_without_valid_label_is_skipped():
    assert parse_row({"classification": "", "Method": "GET"}) is None
