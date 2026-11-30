"""Xem nhanh hình: render trang đầu của các PDF trong figures/ ra PNG (cần pymupdf).

Chạy: python preview.py <tên1> [<tên2> ...] [--out DIR] [--dpi 110]
"""
import argparse
import pathlib
import tempfile

import pymupdf

HERE = pathlib.Path(__file__).resolve().parent
ap = argparse.ArgumentParser()
ap.add_argument("names", nargs="+")
ap.add_argument("--out", default=tempfile.gettempdir())
ap.add_argument("--dpi", type=int, default=110)
a = ap.parse_args()
for name in a.names:
    pdf = HERE.parent / (name if name.endswith(".pdf") else name + ".pdf")
    doc = pymupdf.open(pdf)
    page = doc[0]
    out = pathlib.Path(a.out) / (pdf.stem + ".png")
    page.get_pixmap(dpi=a.dpi).save(out)
    print(f"{out}  pages={len(doc)}  size={page.rect.width:.0f}x{page.rect.height:.0f}pt")
