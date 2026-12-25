"""Khoảng cách thật giữa hai yêu cầu tải trang Tiki liên tiếp, tới 21:00 ngày 24/12/2026. Chỉ đọc.
Lúc gửi = fetched_at - elapsed_ms trong metadata.json của phản hồi gốc. Khác với started_at ở do.sql:
started_at là lúc nhận việc, trước bước kiểm tra robots.txt và chờ giãn cách.
Chạy: python gian_cach.py C:/ecomdata/lake/bronze/marketplace"""
import datetime as dt, json, os, sys
CUT = dt.datetime(2026, 12, 24, 14, tzinfo=dt.timezone.utc)

if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf8")
    root = os.path.abspath(os.path.join(sys.argv[1], "raw", "marketplace=tiki"))
    if os.name == "nt": root = "\\\\?\\" + root
    sent = []
    for d, _, fs in os.walk(root):
        if "metadata.json" not in fs: continue
        with open(os.path.join(d, "metadata.json"), encoding="utf8") as h: m = json.load(h)
        t = dt.datetime.fromisoformat(m["raw_artifact"]["fetched_at"])
        if t < CUT: sent.append(t - dt.timedelta(milliseconds=m["response"]["elapsed_ms"]))
    sent.sort()
    g = sorted((b - a).total_seconds() for a, b in zip(sent, sent[1:]))
    q = lambda p: round(g[int(p * (len(g) - 1))], 3)
    print("yêu cầu", len(sent), "khoảng cách", len(g))
    print("nhỏ nhất", round(g[0], 3), "p0,1", q(.001), "p1", q(.01), "p50", q(.5), "p99", q(.99))
    for x in (1, 1.9, 1.95, 1.99, 2): print("dưới", x, "s:", sum(v < x for v in g))
    print("mười khoảng nhỏ nhất", [round(v, 3) for v in g[:10]])
    # Khoảng ngắn có lặp theo chu kỳ đồng bộ đồng hồ của máy ảo Docker (WSL2) không?
    short = [b for a, b in zip(sent, sent[1:]) if (b - a).total_seconds() < 1.99]
    p = [(b - a).total_seconds() for a, b in zip(short, short[1:])]
    p = [v for v in p if v < 200]
    near = lambda T: sum(min(v % T, T - v % T) <= 3 for v in p) / len(p)
    print("cặp khoảng ngắn liền nhau (cách < 200 s):", len(p), "trung vị", round(sorted(p)[len(p) // 2], 1), "s")
    print("tỉ lệ là bội của T (sai số 3 s; ngẫu nhiên thì khoảng 6/T):", {T: (round(near(T), 2), round(6 / T, 2)) for T in (20, 25, 28, 29, 30, 31, 35)})
