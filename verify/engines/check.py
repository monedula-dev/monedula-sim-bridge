"""Read the bridge's tables with real engines and compare with the rows the
fake host's model says each snapshot holds (expected.json from serve).

Run by check.sh in python:3.12 with pyiceberg[pyarrow] and duckdb, network
host, against `serve` on 127.0.0.1:19181 (catalog) and :19182 (S3).
"""
import datetime
import json
import sys

CATALOG = "http://127.0.0.1:19181"


def norm(v):
    if isinstance(v, datetime.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=datetime.timezone.utc)
        delta = v - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        return float(delta // datetime.timedelta(microseconds=1))
    if isinstance(v, bool) or v is None or isinstance(v, str):
        return v
    if isinstance(v, (int, float)):
        return float(v)
    return v


def canon(rows):
    return sorted(json.dumps(sorted((k, norm(v)) for k, v in r.items())) for r in rows)


def report(results, client, table, case, ok, detail=""):
    results.append((client, table, case, ok, detail))
    print(f"{client:9} {table:16} {case:28} {ok}{(' - ' + detail) if detail else ''}", flush=True)


def check_pyiceberg(expected, results):
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import ForbiddenError

    cat = load_catalog("sim", type="rest", uri=CATALOG)
    names = sorted(".".join(ns) for ns in cat.list_namespaces())
    report(results, "pyiceberg", "-", "list namespaces", "pass" if names == ["aiven", "default", "iceberg", "lkc-sim", "redpanda"] else "FAIL", str(names))
    for name, e in sorted(expected.items()):
        ident = tuple(e["namespace"]) + (e["name"],)
        t = cat.load_table(ident)
        for s in e["snapshots"]:
            case = f"snapshot {s['id']}" + (" (current)" if s["id"] == e["current"] else "")
            try:
                got = t.scan(snapshot_id=s["id"]).to_arrow().to_pylist()
            except Exception as ex:  # noqa: BLE001
                msg = str(ex)
                if "equality deletes" in msg:
                    report(results, "pyiceberg", name, case, "n/a", "PyIceberg does not read equality deletes")
                else:
                    report(results, "pyiceberg", name, case, "FAIL", msg[:300])
                continue
            ok = canon(got) == canon(s["rows"])
            report(results, "pyiceberg", name, case, "pass" if ok else "FAIL", "" if ok else f"got {canon(got)} want {canon(s['rows'])}")
    # A write is refused with the catalog's 403.
    t = cat.load_table(("lkc-sim", "orders"))
    try:
        import pyarrow as pa
        t.append(pa.Table.from_pylist([], schema=t.schema().as_arrow()))
        report(results, "pyiceberg", "lkc-sim.orders", "append refused", "FAIL", "the append succeeded")
    except ForbiddenError as ex:
        report(results, "pyiceberg", "lkc-sim.orders", "append refused", "pass", str(ex)[:120])
    except Exception as ex:  # noqa: BLE001
        report(results, "pyiceberg", "lkc-sim.orders", "append refused", "pass" if "403" in str(ex) or "read-only" in str(ex) else "FAIL", f"{type(ex).__name__}: {str(ex)[:160]}")


def check_duckdb(expected, results):
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
    version = con.execute("SELECT version()").fetchone()[0]
    print("duckdb", version, flush=True)
    attached = False
    for opt in ("ENDPOINT", "URI"):
        try:
            con.execute(f"ATTACH 'sim' AS lake (TYPE iceberg, {opt} '{CATALOG}', AUTHORIZATION_TYPE 'none')")
            attached = True
            break
        except Exception as ex:  # noqa: BLE001
            last = ex
    if not attached:
        report(results, "duckdb", "-", "attach", "FAIL", str(last)[:300])
        return
    report(results, "duckdb", "-", "attach", "pass", version)
    for name, e in sorted(expected.items()):
        ns = ".".join(e["namespace"])
        ref = f'lake."{ns}"."{e["name"]}"'
        for s in e["snapshots"]:
            case = f"snapshot {s['id']}" + (" (current)" if s["id"] == e["current"] else "")
            q = f"SELECT * FROM {ref}" + ("" if s["id"] == e["current"] else f" AT (VERSION => {s['id']})")
            try:
                cur = con.execute(q)
                cols = [d[0] for d in cur.description]
                got = [dict(zip(cols, r)) for r in cur.fetchall()]
            except Exception as ex:  # noqa: BLE001
                report(results, "duckdb", name, case, "FAIL", str(ex)[:300])
                continue
            ok = canon(got) == canon(s["rows"])
            report(results, "duckdb", name, case, "pass" if ok else "FAIL", "" if ok else f"got {canon(got)} want {canon(s['rows'])}")
    try:
        con.execute("""INSERT INTO lake."lkc-sim".orders (key, cflt_metadata_topic, cflt_metadata_partition, cflt_metadata_offset) VALUES ('x', 'orders', 0, 99)""")
        report(results, "duckdb", "lkc-sim.orders", "insert refused", "FAIL", "the insert succeeded")
    except Exception as ex:  # noqa: BLE001
        msg = str(ex)
        report(results, "duckdb", "lkc-sim.orders", "insert refused", "pass" if ("403" in msg or "read-only" in msg or "not support" in msg.lower()) else "FAIL", msg[:200])


def main():
    expected = json.load(open(sys.argv[1]))
    clients = sys.argv[2].split(",") if len(sys.argv) > 2 else ["pyiceberg", "duckdb"]
    results = []
    for c in clients:
        try:
            {"pyiceberg": check_pyiceberg, "duckdb": check_duckdb}[c](expected, results)
        except Exception as ex:  # noqa: BLE001
            report(results, c, "-", "client", "FAIL", f"{type(ex).__name__}: {str(ex)[:300]}")
    failed = [r for r in results if r[3] == "FAIL"]
    print(f"\n{len(results)} checks, {len(failed)} failed")
    sys.exit(1 if failed else 0)


main()
