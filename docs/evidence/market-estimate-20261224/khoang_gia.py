"""Số bán, GMV ước tính theo khoảng giá, bỏ ngành Voucher; cùng luật với uoc_tinh.py, khoảng giá theo giá cuối ngày như mart."""
import collections, datetime as dt, glob, multiprocessing as mp, sys
from uoc_tinh import VN, grade, one
B = [(0, "<100k"), (1e5, "100-300k"), (3e5, "300k-1tr"), (1e6, "1-5tr"), (5e6, ">=5tr")]
if __name__ == "__main__":
    obs, cat = collections.defaultdict(list), {}
    with mp.Pool(4) as pool:
        for o, m in pool.imap(one, glob.glob(sys.argv[1] + "/records/source=tiki/**/*.jsonl.gz", recursive=True), chunksize=100):
            for x in o: obs[x[0]].append(x)
            cat.update({k: v[0] for k, v in m.items()})
    r = collections.defaultdict(lambda: [0, 0.0])
    for i, rows in obs.items():
        if cat[i].startswith("Voucher"): continue
        rows.sort(key=lambda x: x[1])
        last = {(dt.datetime.fromtimestamp(x[1], dt.timezone.utc) + VN).date(): x[3] for x in rows}
        for d, (_, u, g) in grade(rows, False).items():
            if u:
                n = [name for lo, name in B if last[d] >= lo][-1]; r[n][0] += u; r[n][1] += g
    U, G = (sum(v[k] for v in r.values()) for k in (0, 1))
    for _, n in B: print(n, r[n][0], round(r[n][1] / 1e6, 1), f"{r[n][0]/U:.1%}", f"{r[n][1]/G:.1%}")
    print("tổng".encode("ascii", "replace").decode(), U, round(G / 1e6, 1))
