"""Ước tính thị trường Tiki 19-24/12/2026 (cắt 21:00 ngày 24/12, giờ Việt Nam), đọc thẳng Bronze/records.

Áp dụng đúng luật sales-estimate.v1 của hệ thống (processing/batch/market.py, domain/sales_estimate.py):
bỏ dòng quảng cáo, mỗi sản phẩm một lần trên mỗi trang, bước hợp lệ khi bộ đếm không giảm và hai lần thấy
cách nhau <= 48 giờ, ngày có bước giảm -> UNSTABLE_COUNTER, có bước nhảy -> SUSPECT_JUMP, không bước hợp lệ
-> NO_SIGNAL. Phần "cùng biến thể" chỉ so hai lần thấy liên tiếp của cùng seller_product_id.
Chỉ đọc. Chạy: python uoc_tinh.py C:/ecomdata/lake/bronze/marketplace
"""
import collections, csv, datetime as dt, glob, gzip, json, multiprocessing as mp, re, sys

CUT = dt.datetime(2026, 12, 24, 14, tzinfo=dt.timezone.utc)
VN = dt.timedelta(hours=7)

def one(f):
    out, seen, meta = [], set(), {}
    for line in gzip.open(f, "rt", encoding="utf8"):
        r = json.loads(line)
        if r.get("record_kind") != "listing_row": continue
        t = dt.datetime.fromisoformat(r["fetched_at"])
        if t >= CUT: return [], {}
        p = r["payload"]; i = p.get("id")
        if p.get("advertisement") or i is None or i in seen or p.get("price") is None: continue
        seen.add(i)
        a = (p.get("visible_impression_info") or {}).get("amplitude") or {}
        q = p.get("quantity_sold") or {}
        out.append((i, t.timestamp(), q.get("value"), p["price"], p.get("seller_product_id"), p.get("original_price") or 0))
        meta[i] = (a.get("category_l1_name") or "?", p.get("brand_name") or "?", p.get("seller_name") or "?", p.get("name"))
    return out, meta

def grade(rows, by_variant):
    """rows của một sản phẩm, đã xếp theo thời gian -> {ngày: (trạng thái, số bán, GMV)}"""
    days = collections.defaultdict(lambda: dict(v=0, u=0, dec=False, jump=False, p=[]))
    prev = {}
    for _, t, s, price, var, _ in rows:
        d = days[(dt.datetime.fromtimestamp(t, dt.timezone.utc) + VN).date()]
        d["p"].append(price)
        k = var if by_variant else 0
        if k in prev:
            t0, s0 = prev[k]
            if s is not None and s0 is not None and 0 < t - t0 <= 172800:
                x = s - s0
                if x < 0: d["dec"] = True
                else:
                    d["v"] += 1; d["u"] += x
                    if x > 200 and x > s0: d["jump"] = True
        prev[k] = (t, s)
    out = {}
    for day, d in days.items():
        st = "UNSTABLE_COUNTER" if d["dec"] else "SUSPECT_JUMP" if d["jump"] else "NO_SIGNAL" if not d["v"] else "ESTIMATED"
        u = d["u"] if st == "ESTIMATED" else 0
        out[day] = (st, u, u * sum(d["p"]) / len(d["p"]))
    return out

if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf8")
    files = glob.glob(sys.argv[1] + "/records/source=tiki/**/*.jsonl.gz", recursive=True)
    obs, meta = collections.defaultdict(list), {}
    with mp.Pool(4) as pool:
        for o, m in pool.imap(one, files, chunksize=100):
            for x in o: obs[x[0]].append(x)
            meta.update(m)
    print("sản phẩm", len(obs), "lượt quan sát (không quảng cáo)", sum(map(len, obs.values())))
    for by_variant in (False, True):
        print("\n==", "so trong cùng biến thể" if by_variant else "luật sales-estimate.v1 của hệ thống")
        day = collections.defaultdict(collections.Counter); cat = collections.defaultdict(collections.Counter)
        item = collections.Counter(); itemu = collections.Counter(); band = collections.Counter()
        brand = collections.defaultdict(collections.Counter); seller = collections.Counter(); offers = collections.defaultdict(set); dc = collections.defaultdict(lambda: [0, 0])
        for i, rows in obs.items():
            rows.sort(key=lambda r: r[1]); c, b, s, _ = meta[i]; offers[c].add(i)
            for d, (st, u, g) in grade(rows, by_variant).items():
                day[d][st] += 1; day[d]["units"] += u; day[d]["gmv"] += g; day[d]["selling"] += u > 0
                dc[d, c][0] += u; dc[d, c][1] += g; cat[c]["n"] += 1; cat[c]["est"] += st == "ESTIMATED"; cat[c]["units"] += u; cat[c]["gmv"] += g
                item[i] += g; itemu[i] += u; brand[c][b] += g; seller[s] += g
                if u:
                    p = rows[-1][3]
                    band["<100k" if p < 1e5 else "100-300k" if p < 3e5 else "300k-1tr" if p < 1e6 else "1-5tr" if p < 5e6 else ">=5tr"] += g
        for d in sorted(day): print(d, dict(day[d]))
        tu, tg = sum(x["units"] for x in cat.values()), sum(x["gmv"] for x in cat.values())
        print("tổng số bán", tu, "GMV triệu", round(tg / 1e6, 1), "sản phẩm có bán", sum(v > 0 for v in itemu.values()))
        for c, x in sorted(cat.items(), key=lambda kv: -kv[1]["gmv"])[:14]:
            k = {b: v for b, v in brand[c].items() if b not in ("?", "OEM") and v > 0}; t = sum(k.values()) or 1
            top = sorted(k.items(), key=lambda kv: -kv[1])[:3]
            print(f"{c} | sp {len(offers[c])} | tỉ lệ ước tính {x['est']/x['n']:.2f} | bán {x['units']} | GMV tr {x['gmv']/1e6:.1f} | HHI {sum((v/t)**2 for v in k.values()):.2f} |", [(b, round(v / t, 3)) for b, v in top])
        print("sản phẩm GMV cao:", [(meta[i][3][:60], itemu[i], round(g / 1e6, 1)) for i, g in item.most_common(8)])
        print("sản phẩm bán nhiều:", [(meta[i][3][:60], u) for i, u in itemu.most_common(6)])
        print("người bán:", [(s, round(g / 1e6, 1)) for s, g in seller.most_common(6)], "| khoảng giá:", {k: round(v / 1e6, 1) for k, v in band.items()})
        with open("ngay-%s.csv" % ("bienthe" if by_variant else "v1"), "w", newline="", encoding="utf8") as h:
            w = csv.writer(h); w.writerow(["ngay", "ESTIMATED", "NO_SIGNAL", "UNSTABLE_COUNTER", "SUSPECT_JUMP", "so_ban", "gmv", "sp_co_ban"])
            for d in sorted(day): w.writerow([d, *[day[d][k] for k in ("ESTIMATED", "NO_SIGNAL", "UNSTABLE_COUNTER", "SUSPECT_JUMP", "units")], round(day[d]["gmv"]), day[d]["selling"]])
        with open("ngay-nganh-%s.csv" % ("bienthe" if by_variant else "v1"), "w", newline="", encoding="utf8") as h:
            w = csv.writer(h); w.writerow(["ngay", "nganh", "so_ban", "gmv"])
            for (d, c), (u, g) in sorted(dc.items()):
                if u: w.writerow([d, c, u, round(g)])
        with open("nganh-%s.csv" % ("bienthe" if by_variant else "v1"), "w", newline="", encoding="utf8") as h:
            w = csv.writer(h); w.writerow(["nganh", "san_pham", "ty_le_uoc_tinh", "so_ban", "gmv"])
            for c, x in sorted(cat.items(), key=lambda kv: -kv[1]["gmv"]): w.writerow([c, len(offers[c]), round(x["est"] / x["n"], 4), x["units"], round(x["gmv"])])
    ch = sv = up = down = multi = 0; ds = 0
    for rows in obs.values():
        if len(rows) < 2: continue
        multi += 1; c = False; last = {}
        for r in rows:
            if r[4] in last and last[r[4]] != r[3]: c = True; sv += 1; up += r[3] > last[r[4]]; down += r[3] < last[r[4]]
            last[r[4]] = r[3]
        ch += c; ds += rows[-1][5] > rows[-1][3]
    print("\nsản phẩm thấy >= 2 lần", multi, "có đổi giá (cùng biến thể)", ch, "số lần đổi", sv, "tăng", up, "giảm", down, "đang ghi giảm giá", ds)
