"""Đếm sản phẩm Tiki khác nhau trong Bronze/records theo ngày Việt Nam, cắt tại 21:00 ngày 24/12/2026. Chỉ đọc.
Chạy: python dem_san_pham.py C:/ecomdata/lake/bronze/marketplace"""
import collections, datetime as dt, glob, gzip, json, multiprocessing as mp, os, re, sys
CUT = dt.datetime(2026, 12, 24, 14)

def hour(f):
    d, h = re.search(r"observed_date=(\d{4}-\d\d-\d\d).hour=(\d\d)", f).groups()
    return dt.datetime.fromisoformat(d) + dt.timedelta(hours=int(h))

def one(f):
    out = set(); n = fields = 0
    with gzip.open(f, "rt", encoding="utf8") as h:
        for line in h:
            r = json.loads(line)
            if "listing_row" not in (r.get("record_kind"), r.get("record_type")): continue
            n += 1; p = r.get("payload") or {}; fields = max(fields, len(p))
            out.add(str(p.get("id") or p.get("product_id")))
    return str((hour(f) + dt.timedelta(hours=7)).date()), n, out, os.path.getsize(f), fields

if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf8")
    root = sys.argv[1]
    files = [f for f in glob.glob(root + "/records/source=tiki/**/*.jsonl.gz", recursive=True) if hour(f) < CUT]
    rows = collections.Counter(); ids = collections.defaultdict(set); size = 0; mf = 0
    with mp.Pool(3) as pool:
        for d, n, s, b, k in pool.imap_unordered(one, files, chunksize=100):
            rows[d] += n; ids[d] |= s; size += b; mf = max(mf, k)
    for d in sorted(rows): print(d, "dòng", rows[d], "sản phẩm", len(ids[d]))
    print("tổng dòng", sum(rows.values()), "sản phẩm khác nhau", len(set.union(*ids.values())),
          "thấy ở mọi ngày", len(set.intersection(*ids.values())), "tệp", len(files), "bytes records", size, "số trường cấp một nhiều nhất", mf)
    raw = [f for f in glob.glob(root + "/raw/marketplace=tiki/**/*", recursive=True) if os.path.isfile(f) and hour(f) < CUT]
    print("raw: tệp", len(raw), "bytes", sum(map(os.path.getsize, raw)))
