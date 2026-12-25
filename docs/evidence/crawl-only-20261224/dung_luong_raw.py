"""Dung lượng Bronze/raw của Tiki tới 21:00 ngày 24/12/2026 (đường dẫn dài hơn 260 ký tự nên cần tiền tố \\\\?\\)."""
import datetime as dt, os, re
n = b = 0
for r, _, fs in os.walk('\\\\?\\C:\\ecomdata\\lake\\bronze\\marketplace\\raw\\marketplace=tiki'):
    for f in fs:
        p = os.path.join(r, f)
        d, h = re.search(r"observed_date=(\d{4}-\d\d-\d\d).hour=(\d\d)", p).groups()
        if dt.datetime.fromisoformat(d) + dt.timedelta(hours=int(h)) >= dt.datetime(2026, 12, 24, 14): continue
        n += 1; b += os.path.getsize(p)
print("raw files", n, "bytes", b)
