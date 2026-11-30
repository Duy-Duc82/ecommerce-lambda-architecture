"""Biểu đồ của báo cáo (matplotlib), ghi PDF vào docs/report/figures/.

Nguồn số liệu (không có số nào tự đặt, trừ Hình 4.2 là minh hoạ theo chú thích của chính hình):
  fig-4-2  : thời lượng minh hoạ ghi trong ô hình (c4/5-dieu-phoi.tex), làm tròn theo bậc độ lớn đo 13-14/11.
  fig-12-1 : data/gold-rows.csv  <- docs/evidence/fullrun-20261114/theo-doi.log (dòng "batch: ... gold=").
  fig-12-2 : docs/evidence/fullrun-20261114/bao-cao-ml.json, performance.stage_seconds (timings/<stage>.json
             của từng run); bỏ run 0500Z (chạy lại sau khi dừng, RAM 1,7 GB, xem KET-QUA.md mục 6).
  fig-12-3 : data/speed-p95.csv  <- theo-doi.log (dòng "-- speed (1h)", p95 trong 1 giờ trước lúc kiểm).
             Log chỉ có p95, không có p50.
  fig-6-2  : data/speed-saturation.csv <- data/ops/bench/speed-cost-*.json (saturated_rows_per_second),
             khớp Bảng tab:contrib-speed.
Chạy: python charts.py
"""
import csv
import json
import pathlib
from datetime import datetime

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

HERE = pathlib.Path(__file__).resolve().parent
DATA = HERE / "data"
OUT = HERE.parent
EVID = HERE.parents[2] / "evidence" / "fullrun-20261114"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": "#e5e7eb", "grid.linewidth": 0.6, "axes.axisbelow": True,
    "axes.edgecolor": "#9ca3af", "axes.labelcolor": "#191919", "xtick.color": "#444444",
    "ytick.color": "#444444", "text.color": "#191919", "pdf.fonttype": 42,
})
# Bảng màu phân loại cố định (thứ tự không đổi giữa các hình)
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]
MUTED = "#9ca3af"
W = 6.3  # inch ~ 16 cm


def vn(x, nd=0):
    """Số kiểu Việt Nam: chấm ngăn nghìn, phẩy thập phân."""
    s = f"{x:,.{nd}f}"
    return s.replace(",", "\0").replace(".", ",").replace("\0", ".")


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / f"{name}.pdf")
    plt.close(fig)
    print(OUT / f"{name}.pdf")


def run_label(run_id):  # mp-20261113T1800Z -> "13/11\n18:00"
    d = run_id[3:]
    return f"{d[6:8]}/{d[4:6]}\n{d[9:11]}:{d[11:13]}"


# ------------------------------------------------------------------ fig-4-2: Gantt một giờ (minh hoạ)
def gantt():
    fig, ax = plt.subplots(figsize=(W, 2.8))
    lanes = ["P1 thu thập", "P3 speed", "P9 es-projector", "P5 run mp-…T1000Z"]
    y = {k: i for i, k in enumerate(reversed(lanes))}
    for lane in lanes[:3]:
        ax.barh(y[lane], 60, left=0, height=0.5, color=SERIES[0], alpha=0.35, edgecolor="white")
        ax.text(30, y[lane], "chạy liên tục", ha="center", va="center", fontsize=9)
    steps = [("chờ cửa sổ ổn định", 10, MUTED), ("silver", 2, SERIES[0]), ("dimensions", 4, SERIES[1]),
             ("facts", 2, SERIES[2]), ("marts", 2, SERIES[3]), ("quality → publish → promote", 3, SERIES[4])]
    t, lane = 0, y[lanes[3]]
    for i, (name, d, c) in enumerate(steps):
        ax.barh(lane, d, left=t, height=0.5, color=c, edgecolor="white", linewidth=1.5,
                hatch="//" if i == 0 else None, label=name)
        t += d
    ax.legend(ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.32), frameon=False, fontsize=8.5,
              handlelength=1.3, columnspacing=1.2)
    ax.set_yticks(list(y.values()), list(y.keys()))
    ax.set_xlim(0, 60)
    ax.set_ylim(-0.6, len(lanes) - 0.5)
    ax.set_xticks(range(0, 61, 10), [f"10:{m:02d}" if m < 60 else "11:00" for m in range(0, 61, 10)])
    ax.set_xlabel("giờ UTC")
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    save(fig, "fig-4-2-gantt-mot-gio")


# ------------------------------------------------------------------ fig-12-1: dòng Gold theo run
def gold_rows():
    rows = list(csv.DictReader(open(DATA / "gold-rows.csv", encoding="utf-8")))
    x = [run_label(r["run_id"]) for r in rows]
    v = [int(r["gold_rows"]) / 1e6 for r in rows]
    fig, ax = plt.subplots(figsize=(W, 2.6))
    ax.plot(x, v, color=SERIES[0], lw=2, marker="o", ms=5)
    for i in (0, 4, len(v) - 1):
        ax.annotate(vn(int(rows[i]["gold_rows"])), (i, v[i]), xytext=(0, 7), textcoords="offset points",
                    ha="center", fontsize=8.5)
    ax.set_ylim(1.3, 2.1)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda y, _: vn(y, 1)))
    ax.set_ylabel("triệu dòng")
    ax.set_xlabel("lượt chạy (giờ as_of, UTC)")
    ax.tick_params(axis="x", labelsize=8.5)
    save(fig, "fig-12-1-gold-rows-theo-run")


# ------------------------------------------------------------------ fig-12-2: thời gian stage theo run
def stage_times():
    perf = json.load(open(EVID / "bao-cao-ml.json", encoding="utf-8"))["performance"]["stage_seconds"]
    runs = [r for r in perf if r != "mp-20261114T0500Z"]
    stages = [("silver", ["silver"]), ("dimensions", ["dimensions"]), ("facts", ["facts"]),
              ("marts", ["marts"]), ("quality", ["quality"]), ("publish + promote", ["publish", "promote"])]
    x = [run_label(r) for r in runs]
    fig, ax = plt.subplots(figsize=(W, 3.0))
    bottom = [0.0] * len(runs)
    for (name, keys), c in zip(stages, SERIES):
        vals = [sum(perf[r][k] for k in keys) / 60 for r in runs]
        ax.bar(x, vals, bottom=bottom, color=c, width=0.62, label=name, edgecolor="white", linewidth=1)
        bottom = [b + v for b, v in zip(bottom, vals)]
    for i, b in enumerate(bottom):
        ax.text(i, b + 0.2, vn(b, 1), ha="center", fontsize=8.5)
    ax.set_ylabel("phút")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda y, _: vn(y, 1) if y % 1 else vn(y)))
    ax.set_xlabel("lượt chạy (giờ as_of, UTC)")
    ax.set_ylim(0, max(bottom) * 1.12)
    ax.tick_params(axis="x", labelsize=8.5)
    ax.legend(ncol=6, loc="lower center", bbox_to_anchor=(0.5, 1.0), frameon=False, fontsize=8.5,
              handlelength=1.1, columnspacing=0.9)
    save(fig, "fig-12-2-thoi-gian-stage")


# ------------------------------------------------------------------ fig-12-3: độ trễ speed p95
def speed_latency():
    rows = list(csv.DictReader(open(DATA / "speed-p95.csv", encoding="utf-8")))
    ts = [datetime.strptime(r["checked_at_utc"], "%Y-%m-%dT%H:%M:%SZ") for r in rows]
    x = [t.strftime("%H:%M") for t in ts]
    v = [int(r["p95_ms"]) / 1000 for r in rows]
    fig, ax = plt.subplots(figsize=(W, 2.5))
    ax.axhline(60, color=MUTED, lw=1, ls="--")
    ax.text(len(x) - 1, 63, "2 × trigger 30 s", ha="right", va="bottom", fontsize=8.5, color="#666666")
    ax.plot(x, v, color=SERIES[6], lw=2, marker="o", ms=5, label="p95")
    ax.annotate(f"{vn(v[0], 1)} s (xử lý tồn đọng Kafka)", (0, v[0]), xytext=(8, -3), textcoords="offset points",
                fontsize=8.5, va="center")
    ax.set_ylim(0, 195)
    ax.set_ylabel("độ trễ p95 (s)")
    ax.set_xlabel("thời điểm kiểm (UTC, 13–14/11/2026); mỗi điểm là p95 của 1 giờ trước đó")
    ax.tick_params(axis="x", labelsize=8.5)
    save(fig, "fig-12-3-do-tre-speed")


# ------------------------------------------------------------------ fig-6-2: bão hoà speed qua tối ưu
def speed_saturation():
    rows = list(csv.DictReader(open(DATA / "speed-saturation.csv", encoding="utf-8")))
    x = [r["step"] for r in rows]
    v = [int(r["saturated_rows_per_second"]) for r in rows]
    fig, ax = plt.subplots(figsize=(W, 2.5))
    bars = ax.bar(x, v, color=[MUTED] + [SERIES[0]] * 3, width=0.55)
    ax.bar_label(bars, labels=[vn(b) for b in v], padding=3, fontsize=9.5)
    ax.set_ylim(0, 500)
    ax.set_ylabel("bản ghi / giây")
    ax.grid(axis="x", visible=False)
    save(fig, "fig-6-2-speed-truoc-sau")


if __name__ == "__main__":
    gantt()
    gold_rows()
    stage_times()
    speed_latency()
    speed_saturation()
