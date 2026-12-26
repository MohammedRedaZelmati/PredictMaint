"""Build the SmartPredict report (PDF) from the evidence archived in docs/evidence/.

Run from the repository root: python rapport/build_report.py
Scores, error analysis and KPI curves are computed here from the exported CSV files;
this script does not train or benchmark anything.
"""

import csv
import html
import json
import math
import re
from pathlib import Path

from reportlab.graphics.shapes import Circle, Drawing, Line, Polygon, Rect, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.lib.utils import ImageReader
from reportlab.platypus import (
    HRFlowable, Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate,
    Spacer, Table, TableStyle,
)


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "rapport" / "SmartPredict_Rapport.pdf"
COMPARISON_PATH = ROOT / "docs" / "evidence" / "model_v001" / "comparison.csv"
with COMPARISON_PATH.open(encoding="utf-8", newline="") as comparison_file:
    COMPARISON = list(csv.DictReader(comparison_file))
B0 = next(row for row in COMPARISON if row["candidate"] == "B0")
LR = next(row for row in COMPARISON if row["candidate"] == "M1")
RF = next(row for row in COMPARISON if row["candidate"] == "M2")
GBT = sorted((row for row in COMPARISON if row["candidate"] == "M3"),
             key=lambda row: float(row["rmse"]))


def decimal(value, places=2):
    return f"{float(value):.{places}f}".replace(".", ",")


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


EVIDENCE = ROOT / "docs" / "evidence"
KPIS = {(row["metric_name"], row["dimension_value"]): float(row["metric_value"])
        for row in read_csv(EVIDENCE / "kpi_snapshot_164.csv")}
IMPORTANCES = [(row["feature"], float(row["importance"]))
               for row in read_csv(EVIDENCE / "model_v001" / "feature_importances.csv")]
# Official test: (true capped RUL, predicted RUL) for the last observed cycle of 100 engines.
TEST = [(float(row["target_rul"]), float(row["predicted_rul_cycles"]))
        for row in read_csv(EVIDENCE / "model_v001" / "predictions_test.csv")]


def rmse(pairs):
    return math.sqrt(sum((p - t) ** 2 for t, p in pairs) / len(pairs))


def mae(pairs):
    return sum(abs(p - t) for t, p in pairs) / len(pairs)


COMPARISON_R2 = read_csv(EVIDENCE / "model_v001" / "comparison_r2.csv")  # RMSE, MAE and R2, same 60 snapshots
EDA = EVIDENCE / "eda"


def r2_of(candidate, **params):
    """R2 of one validation candidate, found by its id and, for GBT, by its parameters."""
    for row in COMPARISON_R2:
        if row["candidate"] == candidate and all(
                json.loads(row["params"]).get(key) == value for key, value in params.items()):
            return float(row["r2"])
    raise KeyError((candidate, params))


VALIDATION_STD = math.sqrt(float(GBT[0]["rmse"]) ** 2 / (1 - r2_of("M3", maxDepth=5, maxIter=60, stepSize=0.05)))


def band(rul):
    return 0 if rul <= 20 else 1 if rul <= 50 else 2


TEST_RMSE, TEST_MAE = rmse(TEST), mae(TEST)
TEST_MEAN = sum(t for t, _ in TEST) / len(TEST)
TEST_R2 = 1 - sum((p - t) ** 2 for t, p in TEST) / sum((t - TEST_MEAN) ** 2 for t, _ in TEST)
MEDIAN_RMSE = rmse([(t, 105.0) for t, _ in TEST])  # B0 applied to the same 100 engines
TEST_STD = math.sqrt(sum((t - TEST_MEAN) ** 2 for t, _ in TEST) / len(TEST))
TEST_R2_MEDIAN = 1 - sum((105.0 - t) ** 2 for t, _ in TEST) / sum((t - TEST_MEAN) ** 2 for t, _ in TEST)
BY_BAND = [[pair for pair in TEST if band(pair[0]) == index] for index in range(3)]
CONFUSION = [[sum(band(p) == column for _, p in BY_BAND[line]) for column in range(3)]
             for line in range(3)]
WITHIN = {limit: sum(abs(p - t) <= limit for t, p in TEST) for limit in (10, 20)}
NAVY = colors.HexColor("#13243A")
BLUE = colors.HexColor("#2563A6")
TEAL = colors.HexColor("#0D766E")
PALE = colors.HexColor("#EAF1F7")
MUTED = colors.HexColor("#526476")
LIGHT = colors.HexColor("#F5F8FB")
RED = colors.HexColor("#C2413B")

styles = getSampleStyleSheet()
styles.add(ParagraphStyle(
    name="CoverTitle", fontName="Helvetica-Bold", fontSize=26, leading=31,
    textColor=NAVY, alignment=TA_CENTER, spaceAfter=16,
))
styles.add(ParagraphStyle(
    name="CoverSub", fontName="Helvetica", fontSize=13, leading=19,
    textColor=MUTED, alignment=TA_CENTER, spaceAfter=11,
))
styles.add(ParagraphStyle(
    name="SectionX", fontName="Helvetica-Bold", fontSize=16, leading=20,
    textColor=NAVY, spaceBefore=0, spaceAfter=12,
))
styles.add(ParagraphStyle(
    name="SubX", fontName="Helvetica-Bold", fontSize=10.5, leading=14,
    textColor=BLUE, spaceBefore=10, spaceAfter=5,
))
styles.add(ParagraphStyle(
    name="BodyX", fontName="Helvetica", fontSize=9.2, leading=13.3,
    textColor=NAVY, spaceAfter=7,
))
styles.add(ParagraphStyle(
    name="SmallX", fontName="Helvetica", fontSize=8, leading=11.2,
    textColor=NAVY, spaceAfter=5,
))
styles.add(ParagraphStyle(
    name="MutedX", fontName="Helvetica", fontSize=8, leading=11,
    textColor=MUTED, spaceAfter=5,
))
styles.add(ParagraphStyle(
    name="TableHeadX", fontName="Helvetica-Bold", fontSize=8, leading=10.4,
    textColor=colors.white,
))
styles.add(ParagraphStyle(
    name="TableCellX", fontName="Helvetica", fontSize=7.7, leading=10.2,
    textColor=NAVY,
))


def para(text, style="BodyX"):
    # ReportLab treats <split> as markup. Escape code spans before parsing, and render
    # them in Courier instead of leaving Markdown backticks visible in the PDF.
    def code_span(match):
        escaped = html.escape(match.group(1), quote=False)
        return f'<font name="Courier" color="#24527A">{escaped}</font>'

    return Paragraph(re.sub(r"`([^`]+)`", code_span, text), styles[style])


def section(title):
    return para(title, "SectionX")


def sub(title):
    return para(title, "SubX")


def bullet(text):
    return para("- " + text)


def table(headers, rows, widths, *, header=True):
    data = []
    if header:
        data.append([para(str(value), "TableHeadX") for value in headers])
    data += [[para(str(value), "TableCellX") for value in row] for row in rows]
    result = Table(data, colWidths=widths, hAlign="LEFT", repeatRows=1 if header else 0)
    commands = [
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 7),
        ("RIGHTPADDING", (0, 0), (-1, -1), 7),
        ("TOPPADDING", (0, 0), (-1, -1), 6),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
        ("LINEBELOW", (0, -1), (-1, -1), 0.4, colors.HexColor("#CAD7E4")),
    ]
    if header:
        commands += [("BACKGROUND", (0, 0), (-1, 0), NAVY)]
        first_data_row = 1
    else:
        first_data_row = 0
    for row_index in range(first_data_row, len(data)):
        if (row_index - first_data_row) % 2:
            commands.append(("BACKGROUND", (0, row_index), (-1, row_index), LIGHT))
    result.setStyle(TableStyle(commands))
    return result


def arrow(drawing, x1, y1, x2, y2):
    drawing.add(Line(x1, y1, x2, y2, strokeColor=BLUE, strokeWidth=1.4))
    if abs(x2 - x1) >= abs(y2 - y1):
        sign = 1 if x2 > x1 else -1
        points = [x2, y2, x2 - sign * 5, y2 + 3, x2 - sign * 5, y2 - 3]
    else:
        sign = 1 if y2 > y1 else -1
        points = [x2, y2, x2 - 3, y2 - sign * 5, x2 + 3, y2 - sign * 5]
    drawing.add(Polygon(points=points, fillColor=BLUE, strokeColor=BLUE))


def box(drawing, x, y, width, height, label, shade=PALE):
    drawing.add(Rect(x, y, width, height, rx=5, ry=5,
                     fillColor=shade, strokeColor=BLUE, strokeWidth=0.7))
    drawing.add(String(x + width / 2, y + height / 2 - 2.5, label,
                       fontName="Helvetica-Bold", fontSize=8, fillColor=NAVY,
                       textAnchor="middle"))


def architecture_diagram():
    d = Drawing(500, 195)
    box(d, 0, 144, 75, 34, "FD001 local")
    box(d, 98, 144, 66, 34, "Kafka")
    box(d, 190, 144, 82, 34, "Archive Spark")
    box(d, 299, 144, 74, 34, "HDFS Bronze")
    box(d, 399, 144, 95, 34, "Silver / Gold")
    arrow(d, 75, 161, 98, 161)
    arrow(d, 164, 161, 190, 161)
    arrow(d, 272, 161, 299, 161)
    arrow(d, 373, 161, 399, 161)
    box(d, 399, 76, 95, 34, "Pipeline ML v001")
    arrow(d, 446, 144, 446, 110)
    box(d, 98, 14, 104, 34, "Inférence Spark")
    box(d, 257, 14, 105, 34, "PostgreSQL")
    box(d, 407, 14, 87, 34, "Streamlit")
    arrow(d, 131, 144, 131, 48)
    d.add(Line(399, 93, 172, 93, strokeColor=BLUE, strokeWidth=1.4))
    arrow(d, 172, 93, 172, 48)
    arrow(d, 202, 31, 257, 31)
    arrow(d, 362, 31, 407, 31)
    d.add(String(140, 122, "Voie froide : historique, KPI, entraînement", fontName="Helvetica",
                 fontSize=8, fillColor=MUTED))
    d.add(String(181, 66, "Voie chaude : scoring des nouveaux événements", fontName="Helvetica",
                 fontSize=8, fillColor=MUTED))
    return d


def bands_chart():
    d = Drawing(500, 120)
    values = [("0-20", 2100), ("21-50", 3000), ("51-125", 15531)]
    maximum = max(value for _, value in values)
    for index, (label, value) in enumerate(values):
        y = 91 - 36 * index
        d.add(String(0, y + 4, label, fontName="Helvetica-Bold", fontSize=9,
                     fillColor=NAVY))
        d.add(Rect(69, y, value / maximum * 350, 15,
                   fillColor=TEAL if index == 2 else BLUE, strokeColor=None))
        d.add(String(430, y + 4, f"{value:,}".replace(",", " "),
                     fontName="Helvetica-Bold", fontSize=9, fillColor=NAVY))
    return d


def axis_text(d, x, y, text, anchor="middle", size=7.5, bold=False, color=MUTED):
    d.add(String(x, y, text, fontName="Helvetica-Bold" if bold else "Helvetica",
                 fontSize=size, fillColor=color, textAnchor=anchor))


def hbar_chart(rows, *, label_width=150, bar_width=270, highlight=(), places=2, zero=0.0):
    """Horizontal bars with the value written at the end of each bar."""
    step = 17
    d = Drawing(500, step * len(rows) + 4)
    maximum = max(value for _, value in rows)
    for index, (label, value) in enumerate(rows):
        y = step * (len(rows) - 1 - index) + 4
        axis_text(d, label_width - 8, y + 3, label, "end", 8, color=NAVY)
        width = (value - zero) / (maximum - zero) * bar_width
        d.add(Rect(label_width, y, width, 11, strokeColor=None,
                   fillColor=TEAL if label in highlight else BLUE))
        axis_text(d, label_width + width + 5, y + 2.5, decimal(value, places), "start", 8, True, NAVY)
    return d


def scatter_chart():
    """Predicted RUL against true RUL for the 100 official test engines."""
    d = Drawing(500, 196)
    left, bottom, size_x, size_y = 60, 34, 300, 152
    def px(value): return left + value / 130 * size_x
    def py(value): return bottom + value / 130 * size_y
    for tick in (0, 20, 50, 75, 100, 125):
        d.add(Line(left, py(tick), left + size_x, py(tick), strokeColor=colors.HexColor("#E1E9F0"),
                   strokeWidth=0.6))
        axis_text(d, left - 6, py(tick) - 2.5, str(tick), "end")
        axis_text(d, px(tick), bottom - 12, str(tick))
    d.add(Line(px(0), py(0), px(125), py(125), strokeColor=MUTED, strokeWidth=0.9,
               strokeDashArray=[3, 2]))
    for truth, predicted in TEST:
        far = abs(predicted - truth) > 30
        d.add(Circle(px(truth), py(predicted), 2.5, strokeColor=None,
                     fillColor=RED if far else BLUE, fillOpacity=0.75))
    axis_text(d, left + size_x / 2, 6, "RUL réel (cycles, plafonné à 125)", size=8, color=NAVY)
    axis_text(d, left, bottom + size_y + 1, "RUL prédit (cycles)", "start", 8, color=NAVY)
    far_count = sum(abs(p - t) > 30 for t, p in TEST)
    d.add(Circle(384, 148, 3, strokeColor=None, fillColor=BLUE))
    axis_text(d, 392, 145, f"erreur de 30 cycles ou moins ({100 - far_count})", "start", 7, color=NAVY)
    d.add(Circle(384, 133, 3, strokeColor=None, fillColor=RED))
    axis_text(d, 392, 130, f"erreur de plus de 30 ({far_count})", "start", 7, color=NAVY)
    d.add(Line(378, 120, 390, 120, strokeColor=MUTED, strokeDashArray=[3, 2]))
    axis_text(d, 394, 117.5, "prédiction parfaite", "start", 7, color=NAVY)
    return d


def sensor_chart(sensor, title):
    """Mean of one sensor per 50-cycle band (Gold KPI), train split."""
    points = sorted((int(key.split(":")[1]), value) for (name, key), value in KPIS.items()
                    if name == f"{sensor}_mean" and key.startswith("train:"))
    d = Drawing(245, 140)
    left, bottom, size_x, size_y = 42, 28, 195, 88
    low, high = min(v for _, v in points), max(v for _, v in points)
    def px(i): return left + i / (len(points) - 1) * size_x
    def py(v): return bottom + (v - low) / (high - low) * size_y
    for value in (low, (low + high) / 2, high):
        d.add(Line(left, py(value), left + size_x, py(value),
                   strokeColor=colors.HexColor("#E1E9F0"), strokeWidth=0.6))
        axis_text(d, left - 5, py(value) - 2.5, decimal(value, 1), "end", 7)
    for index in range(len(points) - 1):
        d.add(Line(px(index), py(points[index][1]), px(index + 1), py(points[index + 1][1]),
                   strokeColor=BLUE, strokeWidth=1.6))
    for index, (start, value) in enumerate(points):
        d.add(Circle(px(index), py(value), 2.3, fillColor=BLUE, strokeColor=None))
        axis_text(d, px(index), bottom - 11, str(start), size=6.5)
    axis_text(d, left + size_x / 2, 5, "premier cycle de la bande de 50", size=7)
    axis_text(d, left, 128, title, "start", 8, True, NAVY)
    return d


# --- Exploratory data analysis: every number below is read from the CSV files written by batch/eda.py ---
EDA_DESCRIBE = {(row["split"], row["variable"]): row for row in read_csv(EDA / "describe.csv")}
EDA_CORR = {row["variable"]: float(row["pearson_rul"]) for row in read_csv(EDA / "corr_rul.csv")
            if row["pearson_rul"] != ""}
EDA_MATRIX = {(row["variable_a"], row["variable_b"]): float(row["pearson"])
              for row in read_csv(EDA / "corr_matrix.csv")}
EDA_VARIABLES = list(dict.fromkeys(a for a, _ in EDA_MATRIX))
EDA_CONSTANT = [name for (split, name), row in EDA_DESCRIBE.items()
                if split == "train" and float(row["std"]) == 0.0]
EDA_LIFETIMES = [(row["split"], int(row["cycles"])) for row in read_csv(EDA / "lifetimes.csv")]
EDA_RUL_BINS = [(int(row["rul_bin"]), int(row["cycles"])) for row in read_csv(EDA / "rul_histogram.csv")]
EDA_PAIRS = {(a, b): value for (a, b), value in EDA_MATRIX.items() if a < b}
EDA_TRAIN_ROWS = int(EDA_DESCRIBE["train", "cycle"]["count"])


def number(value):
    """French decimal comma with enough digits for tiny settings and large cycle counts alike."""
    value = float(value)
    places = 1 if abs(value) >= 100 else 2 if abs(value) >= 1 else 4
    return "0" if round(value, places) == 0 else decimal(value, places)


def mix(color, amount):
    """White mixed with `color`: amount 0 is white, 1 is the full color."""
    return colors.Color(1 - (1 - color.red) * amount, 1 - (1 - color.green) * amount,
                        1 - (1 - color.blue) * amount)


def short_name(name):
    return {"cycle": "cyc", "op_setting_1": "op1", "op_setting_2": "op2"}.get(name, "s" + name[-2:])


def column_chart(title, categories, series, *, width=245, label_every=1, top_labels=False):
    """Vertical bars; `series` is a list of (legend, color, values) drawn side by side per category."""
    d = Drawing(width, 150)
    left, bottom, size_x, size_y = 30, 30, width - 38, 90
    maximum = max(max(values) for _, _, values in series)
    for fraction in (0.0, 0.5, 1.0):
        y = bottom + fraction * size_y
        d.add(Line(left, y, left + size_x, y, strokeColor=colors.HexColor("#E1E9F0"), strokeWidth=0.6))
        axis_text(d, left - 4, y - 2.5, f"{maximum * fraction:,.0f}".replace(",", " "), "end", 6.5)
    slot = size_x / len(categories)
    bar = slot * 0.8 / len(series)
    for index, label in enumerate(categories):
        for rank, (_, color, values) in enumerate(series):
            height = values[index] / maximum * size_y
            d.add(Rect(left + index * slot + slot * 0.1 + rank * bar, bottom, bar, height,
                       fillColor=color, strokeColor=None))
            if top_labels and values[index] == maximum:
                axis_text(d, left + index * slot + slot / 2, bottom + height + 3,
                          f"{values[index]:,}".replace(",", " "), size=6.5, bold=True, color=NAVY)
        if index % label_every == 0:
            axis_text(d, left + index * slot + slot / 2, bottom - 9, str(label), size=6.5)
    axis_text(d, left, 140, title, "start", 8, True, NAVY)
    for rank, (legend, color, _) in enumerate(series if len(series) > 1 else []):
        d.add(Rect(left + 4 + rank * 70, 124, 7, 7, fillColor=color, strokeColor=None))
        axis_text(d, left + 14 + rank * 70, 125, legend, "start", 7, color=NAVY)
    return d


def lifetime_chart():
    edges = list(range(25, 376, 25))
    counts = {split: [sum(lo <= cycles < lo + 25 for s, cycles in EDA_LIFETIMES if s == split)
                      for lo in edges] for split in ("train", "test")}
    return column_chart("Durée observée par moteur (cycles)", [lo if lo % 50 == 0 else "" for lo in edges],
                        [("train", BLUE, counts["train"]), ("test", TEAL, counts["test"])])


def rul_chart():
    return column_chart("RUL de chaque ligne d'entraînement", [lo for lo, _ in EDA_RUL_BINS],
                        [("lignes", BLUE, [count for _, count in EDA_RUL_BINS])],
                        label_every=2, top_labels=True)


def correlation_chart():
    """Pearson correlation of each variable with the capped RUL, strongest first."""
    rows = sorted(EDA_CORR.items(), key=lambda item: item[1])
    step = 11.5
    d = Drawing(245, step * len(rows) + 44)
    left, plot = 70, 160
    center = left + plot / 2
    top = step * len(rows) + 16
    for tick in (-1.0, -0.5, 0.0, 0.5, 1.0):
        x = center + tick * plot / 2
        d.add(Line(x, 12, x, top, strokeColor=colors.HexColor("#E1E9F0") if tick else MUTED, strokeWidth=0.6))
        axis_text(d, x, 3, decimal(tick, 1) if tick else "0", size=6.5)
    for index, (name, value) in enumerate(rows):
        y = top - step * (index + 1)
        axis_text(d, left - 5, y + 2, name, "end", 6.8, color=NAVY)
        x0, x1 = sorted((center, center + value * plot / 2))
        d.add(Rect(x0, y, x1 - x0, step - 3, strokeColor=None, fillColor=RED if value > 0 else BLUE))
    axis_text(d, 0, top + 18, "Corrélation avec le RUL", "start", 8, True, NAVY)
    return d


def heatmap_chart():
    """Pearson matrix between the 18 varying variables."""
    cell = 11.5
    count = len(EDA_VARIABLES)
    d = Drawing(245, cell * count + 44)
    left, top = 22, cell * count + 24
    for row, a in enumerate(EDA_VARIABLES):
        axis_text(d, left - 3, top - cell * (row + 1) + 3, short_name(a), "end", 5.2, color=NAVY)
        axis_text(d, left + cell * row + cell / 2, top + 3, short_name(a), size=5.2, color=NAVY)
        for column, b in enumerate(EDA_VARIABLES):
            value = EDA_MATRIX[a, b]
            d.add(Rect(left + cell * column, top - cell * (row + 1), cell, cell,
                       fillColor=mix(RED if value > 0 else BLUE, abs(value)),
                       strokeColor=colors.white, strokeWidth=0.4))
    axis_text(d, 0, top + 12, "Corrélation entre variables", "start", 8, True, NAVY)
    return d


def figure(file_name, width, caption):
    path = EVIDENCE / file_name
    pixel_width, pixel_height = ImageReader(str(path)).getSize()
    return KeepTogether([Image(str(path), width=width, height=width * pixel_height / pixel_width),
                         Spacer(1, 4), para(caption, "MutedX")])


def page_decoration(canvas, doc):
    canvas.saveState()
    width, height = A4
    if doc.page > 1:
        canvas.setStrokeColor(colors.HexColor("#D5E0EA"))
        canvas.line(48, height - 39, width - 48, height - 39)
        canvas.setFont("Helvetica-Bold", 7.5)
        canvas.setFillColor(MUTED)
        canvas.drawString(48, height - 31, "SMARTPREDICT  |  PIPELINE BIG DATA DE BOUT EN BOUT")
    canvas.setStrokeColor(colors.HexColor("#D5E0EA"))
    canvas.line(48, 39, width - 48, 39)
    canvas.setFont("Helvetica", 7.5)
    canvas.setFillColor(MUTED)
    canvas.drawString(48, 28, "Mohammed Reda Zelmati  -  Ayman El Baida  |  Décembre 2026")
    canvas.drawRightString(width - 48, 28, f"Page {doc.page}")
    canvas.restoreState()


story = []
story += [Spacer(1, 95), para("SMARTPREDICT", "CoverTitle"),
          para("Pipeline Big Data de bout en bout pour la maintenance prédictive", "CoverSub"),
          para("Prédire le nombre de cycles restants avant la panne d'un turboréacteur", "CoverSub"),
          Spacer(1, 22), HRFlowable(width="65%", color=TEAL, thickness=2, hAlign="CENTER"),
          Spacer(1, 22), para("Mohammed Reda Zelmati  -  Ayman El Baida", "CoverSub"),
          para("Modules : Big Data Plateformes et Big Data Analytics", "CoverSub"),
          para("Enseignante : Pr. El Ghali Btihal", "CoverSub"),
          para("Décembre 2026", "CoverSub"),
          Spacer(1, 35),
          table(["Résultat clé", "Valeur"], [
              ("Modèle retenu", "GBTRegressor (Spark ML), profondeur 5, 60 itérations, pas 0,05"),
              ("Test officiel NASA, 100 moteurs", f"RMSE {decimal(TEST_RMSE)} cycles, MAE {decimal(TEST_MAE)} cycles"),
              ("Référence simple (médiane) sur le même test", f"RMSE {decimal(MEDIAN_RMSE)} cycles"),
              ("Flux temps réel", "13 096 événements prédits, 0 rejet, latence médiane 4,2 s"),
              ("Cluster", "1 master + 2 workers Spark, 1 NameNode + 2 DataNodes, réplication 2"),
          ], [210, 288]), PageBreak()]

story += [section("1. Objectif et réponse à la fiche de projet"),
          para("Une panne de moteur coûte cher, et une révision faite trop tôt gaspille du potentiel. "
               "SmartPredict estime, à chaque cycle, le <b>RUL</b> (<i>remaining useful life</i>) : le nombre de "
               "cycles restants avant la panne. La tâche ML est unique : une <b>régression</b>, avec une cible en "
               "cycles, plafonnée à 125. Le résultat est traduit en trois états pour l'équipe de maintenance : "
               "CRITICAL (20 cycles ou moins), WARNING (de 20 à 50) et HEALTHY (plus de 50)."),
          para("Le système suit deux voies à partir d'un même topic Kafka. La <b>voie froide</b> archive le flux "
               "dans HDFS, calcule les indicateurs et entraîne le modèle. La <b>voie chaude</b> charge ce modèle "
               "et prédit sur les nouveaux événements, jusqu'au tableau de bord."),
          sub("Correspondance avec les exigences"),
          table(["Exigence de la fiche", "Réalisation", "Section"], [
              ("Un master et deux workers Spark", "`spark-master`, `spark-worker-1`, `spark-worker-2` ; tous les jobs sont soumis à `spark://spark-master:7077`", "3"),
              ("NameNode, deux DataNodes, réplication 2, volumes distincts", "`dfs.replication=2` ; un volume Docker par nœud ; `fsck` : réplication moyenne 2,0", "3"),
              ("Source Kafka pour Structured Streaming", "Topic `engine.measurements.v1`, 3 partitions ; producteur Python qui rejoue les fichiers NASA", "2, 6"),
              ("Archivage HDFS en Parquet, analyses batch", "Bronze, Silver et Gold ; indicateurs en Spark SQL", "4"),
              ("Trois techniques ML, puis tuning", "Régression linéaire, forêt aléatoire, gradient boosting ; huit réglages du GBT", "5"),
              ("Analyse exploratoire des données (EDA)", "Statistiques, distributions et corrélations calculées avec Spark (`batch/eda.py`)", "2 bis"),
              ("Référence simple, train et test séparés, MAE, RMSE et R²", "Médiane ; séparation par moteur ; test officiel NASA utilisé une seule fois", "5"),
              ("Modèle chargé au démarrage du streaming", "`PipelineModel` relu depuis HDFS après contrôle du manifeste", "6"),
              ("Prédictions et indicateurs dans une base", "PostgreSQL : tables `predictions`, `batch_kpis`, `model_registry`", "6"),
              ("Tableau de bord actualisé (bonus)", "Streamlit, rafraîchi toutes les 5 secondes", "6"),
              ("Vérification d'une reprise", "Arrêts et redémarrages sur checkpoints, sans perte ni doublon", "6"),
          ], [165, 285, 48]),
          PageBreak()]

story += [section("2. Cas métier, données et qualité"),
          para("Les données viennent du jeu <b>C-MAPSS</b> (<i>Turbofan Engine Degradation Simulation</i>) du NASA "
               "Prognostics Center of Excellence. Nous utilisons le sous-ensemble <b>FD001</b> : une seule condition "
               "de vol et un seul mode de panne, la dégradation du compresseur haute pression. Les données sont "
               "simulées. Elles ont été téléchargées le 21 novembre 2026 depuis le miroir PHM Society, qui demande "
               "de citer la source et n'affiche pas de licence de redistribution explicite : les fichiers restent "
               "donc hors du dépôt Git, dans `data/raw/`."),
          table(["Fichier", "Volume", "Contenu et usage"], [
              ("`train_FD001.txt`", "20 631 lignes, 100 moteurs", "Trajectoires complètes jusqu'à la panne : apprentissage et validation"),
              ("`test_FD001.txt`", "13 096 lignes, 100 autres moteurs", "Trajectoires coupées avant la panne : flux temps réel et test final"),
              ("`RUL_FD001.txt`", "100 valeurs", "Vrai RUL au dernier cycle de chaque moteur test ; jamais envoyé dans Kafka"),
          ], [115, 155, 228]),
          Spacer(1, 6),
          para("Une ligne correspond à <b>un moteur à un cycle</b> (un vol). Elle contient l'identifiant du moteur, le "
               "numéro de cycle, 3 réglages de vol et 21 capteurs. La durée de vie des moteurs d'entraînement va de "
               f"{KPIS['trajectory_min_cycles', 'all']:.0f} à {KPIS['trajectory_max_cycles', 'all']:.0f} cycles, "
               f"avec une moyenne de {decimal(KPIS['trajectory_mean_cycles', 'all'], 1)} et une médiane de "
               f"{KPIS['trajectory_median_cycles', 'all']:.0f}."),
          sub("L'événement Kafka : un contrat strict de 33 champs"),
          table(["Groupe", "Champs", "Rôle"], [
              ("Identité", "`run_id`, `event_id`, `engine_id`, `cycle`, `source_split`", "`event_id` = `fd001:<split>:<moteur>:<cycle>` ; `run_id` (UUID) distingue chaque session de replay"),
              ("Horodatage", "`event_ts`, `published_at`", "Date simulée de la mesure (UTC) et heure réelle de publication, qui sert à mesurer la latence"),
              ("Version", "`schema_version`, `dataset`", "Permet de refuser un format inconnu"),
              ("Mesures", "3 `op_setting`, 21 `sensor`", "Les seules grandeurs physiques disponibles au moment de la prédiction"),
          ], [70, 195, 233]),
          sub("Cible et absence de fuite"),
          para("À l'entraînement, `RUL = min(125, dernier_cycle - cycle)`. Le plafond de 125 traduit un fait physique : "
               "un moteur neuf ne montre aucune usure mesurable, et demander au modèle de distinguer 200 de 250 cycles "
               "restants n'a pas de sens. Le vrai RUL, le dernier cycle ou toute statistique future sont interdits dans "
               "l'événement : un message qui contient un champ en plus, même vide, est rejeté."),
          PageBreak(),
          sub("Les 25 variables explicatives"),
          para("Le modèle reçoit le cycle, les 3 réglages et les 21 capteurs, dans un ordre fixé par "
               "`contracts/feature_columns.json`. Les capteurs les plus informatifs sont présentés ci-dessous."),
          table(["Capteur", "Grandeur physique (documentation C-MAPSS)", "Évolution quand le moteur s'use"], [
              ("`sensor_04`", "Température en sortie de turbine basse pression", "Augmente"),
              ("`sensor_11`", "Pression statique en sortie du compresseur haute pression", "Augmente"),
              ("`sensor_12`", "Débit de carburant rapporté à cette pression", "Diminue"),
              ("`sensor_09`, `sensor_14`", "Vitesse de rotation du corps haute pression (brute et corrigée)", "Varie selon le moteur"),
              ("`sensor_07`", "Pression totale en sortie du compresseur haute pression", "Diminue"),
              ("`sensor_15`", "Taux de dilution", "Augmente"),
          ], [120, 250, 128]),
          Spacer(1, 6),
          para("Sept colonnes sont <b>constantes</b> dans FD001, car il n'y a qu'une condition de vol : `op_setting_3` et "
               "les capteurs 01, 05, 10, 16, 18 et 19. Elles n'apportent aucune information. Nous les avons gardées pour "
               "que le contrat reste complet ; la section 5 montre leur effet, très différent selon l'algorithme."),
          sub("Contrôles de qualité"),
          table(["Moment", "Contrôle", "Résultat mesuré"], [
              ("Fichiers source", "Empreintes SHA-256, 26 champs par ligne, valeurs finies, cycles consécutifs", "Conforme, 0 valeur manquante"),
              ("Producteur", "Validation de chaque événement avant l'envoi", "0 rejet sur 20 631 et 13 096 événements"),
              ("Entrée Spark", "33 clés exactes, types, UTC, cohérence entre clé et identifiant", "4 événements invalides injectés : 4 rejetés"),
              ("Silver", "Doublons identiques supprimés ; mesures contradictoires = arrêt du job", "412 doublons de replay supprimés, 0 conflit"),
          ], [85, 265, 148]),
          Spacer(1, 6),
          para("Les 412 doublons ne sont pas des erreurs : ils viennent de nos replays de test. Bronze garde tout ce qui "
               "est arrivé ; la version logique, sans doublon, est construite ensuite. Ce comptage décrit l'état de "
               "Bronze au 22 novembre 2026, date du calcul des indicateurs."),
          PageBreak()]

def thousands(value):
    return f"{int(value):,}".replace(",", " ")


def eda_row(name, split="train"):
    row = EDA_DESCRIBE[split, name]
    return (f"`{name}`", number(row["mean"]), number(row["std"]), number(row["min"]),
            number(row["median"]), number(row["max"]), thousands(row["iqr_outliers"]))


EDA_SHOWN = ["cycle", "op_setting_1", "op_setting_2", "sensor_04", "sensor_07",
             "sensor_09", "sensor_11", "sensor_12", "sensor_14"]
STRONGEST = sorted(((abs(value), name, value) for name, value in EDA_CORR.items()
                    if name.startswith("sensor_")), reverse=True)[:4]
REDUNDANT = sorted(EDA_PAIRS.items(), key=lambda item: -abs(item[1]))
CORRELATED_PAIRS = sum(abs(value) > 0.8 for value in EDA_PAIRS.values())
AT_CAP = sum(int(row["at_cap"]) for row in read_csv(EDA / "rul_histogram.csv"))
SHIFT = {name: abs(float(EDA_DESCRIBE["test", name]["mean"]) - float(EDA_DESCRIBE["train", name]["mean"]))
         / float(EDA_DESCRIBE["train", name]["std"])
         for name in EDA_VARIABLES}
NULLS = sum(int(row["nulls"]) for row in EDA_DESCRIBE.values())
LIFE = {split: sorted(cycles for s, cycles in EDA_LIFETIMES if s == split) for split in ("train", "test")}

story += [section("2 bis. Analyse exploratoire des données (EDA)"),
          para(f"L'analyse est calculée avec Spark (`batch/eda.py`, `Correlation` de `pyspark.ml.stat` et Spark SQL) sur "
               f"Silver ({thousands(EDA_TRAIN_ROWS)} lignes d'entraînement) et sur Bronze dédoublonné "
               f"({thousands(EDA_DESCRIBE['test', 'cycle']['count'])} lignes de test). Chaque résultat est un petit fichier "
               "CSV, archivé dans `docs/evidence/eda/` ; les figures en sont tirées sans autre calcul. "
               "Les corrélations sont celles de Pearson avec le RUL plafonné à 125 ; elles ne mesurent que "
               "les liens linéaires."),
          sub("Statistiques descriptives (entraînement ; les 25 variables sont dans `describe.csv`)"),
          table(["Variable", "Moyenne", "Écart type", "Min", "Médiane", "Max", "Hors IQR"],
                [eda_row(name) for name in EDA_SHOWN]
                + [("7 colonnes constantes *", "-", "0", "-", "-", "-", "0")],
                [98, 68, 68, 62, 62, 62, 48]),
          Spacer(1, 4),
          para("<b>*</b> `op_setting_3` et les capteurs 01, 05, 10, 16, 18, 19. <i>Hors IQR</i> : lignes situées à plus de "
               "1,5 écart interquartile des quartiles.", "MutedX"),
          para(f"<b>Qualité.</b> Aucune valeur manquante ({NULLS} sur les {len(EDA_DESCRIBE)} couples division-variable). Les valeurs "
               "« hors IQR » sont nombreuses pour `sensor_09` et `sensor_14` "
               f"({thousands(EDA_DESCRIBE['train', 'sensor_09']['iqr_outliers'])} et {thousands(EDA_DESCRIBE['train', 'sensor_14']['iqr_outliers'])} lignes) ; "
               "ces deux capteurs mesurent la vitesse de rotation, qui diffère d'un moteur à l'autre : la distribution est "
               "asymétrique plutôt qu'erronée. Aucune ligne n'est supprimée, et les arbres de décision ne sont pas sensibles "
               "aux valeurs extrêmes."),
          sub("Distributions : durée de vie et cible"),
          Table([[lifetime_chart(), rul_chart()]], colWidths=[249, 249],
                style=[("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0)]),
          para("Figure 1. À gauche, nombre de moteurs par durée observée (classes de 25 cycles). À droite, nombre de lignes "
               "d'entraînement par classe de 10 cycles de RUL.", "MutedX"),
          para(f"Les moteurs d'entraînement vont jusqu'à la panne : {LIFE['train'][0]} à {LIFE['train'][-1]} cycles, médiane "
               f"{KPIS['trajectory_median_cycles', 'all']:.0f}. "
               f"Les trajectoires de test sont coupées avant la panne et donc plus courtes ({LIFE['test'][0]} à {LIFE['test'][-1]} cycles, "
               f"moyenne {decimal(sum(LIFE['test']) / 100, 0)} contre {decimal(sum(LIFE['train']) / 100, 0)}). "
               f"Le plafond à 125 est le trait dominant de la cible : {thousands(AT_CAP)} lignes, soit "
               f"{AT_CAP / EDA_TRAIN_ROWS * 100:.0f} % de l'entraînement, ont exactement un RUL de 125. "
               "Le modèle voit donc surtout des moteurs sains, ce qui justifie l'analyse de l'erreur par niveau de RUL "
               "en section 5."),
          PageBreak(),
          sub("Corrélations"),
          Table([[correlation_chart(), heatmap_chart()]], colWidths=[249, 249],
                style=[("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                       ("VALIGN", (0, 0), (-1, -1), "TOP")]),
          para("Figure 2. À gauche, corrélation de chaque variable avec le RUL (rouge : positive, bleu : négative). À droite, "
               "corrélation entre les 18 variables non constantes (`sNN` = `sensor_NN`, `op1`/`op2` = réglages 1 et 2).", "MutedX"),
          bullet("<b>Des capteurs fortement liés à l'usure.</b> " + ", ".join(
              f"`{name}` ({decimal(value, 2)})" for _, name, value in STRONGEST)
              + f", et `cycle` ({decimal(EDA_CORR['cycle'], 2)}). Un capteur dont la valeur monte quand le RUL baisse a une "
              "corrélation négative : le signe dépend seulement du sens de la dérive du capteur."),
          bullet("<b>Des réglages sans effet linéaire.</b> `op_setting_1` et `op_setting_2` ont une corrélation proche de "
                 f"{decimal(EDA_CORR['op_setting_1'], 2)} avec le RUL : FD001 n'a qu'une condition de vol, ces réglages ne "
                 "sont que du bruit. `sensor_06` est lui aussi presque sans lien "
                 f"({decimal(EDA_CORR['sensor_06'], 2)})."),
          bullet(f"<b>Des variables redondantes.</b> {CORRELATED_PAIRS} paires sur {len(EDA_PAIRS)} dépassent 0,8 en valeur absolue ; la plus "
                 f"forte est `{REDUNDANT[0][0][0]}` / `{REDUNDANT[0][0][1]}` ({decimal(REDUNDANT[0][1], 2)}), deux mesures de la vitesse "
                 "de rotation (brute et corrigée). Les capteurs bougent ensemble avec l'usure : une régression linéaire serait "
                 "instable sur ces colonnes, alors que les arbres tolèrent la redondance."),
          bullet(f"<b>Test et entraînement se ressemblent, à l'âge près.</b> Pour chaque variable, nous comparons les moyennes des deux "
                 f"divisions en écarts types : l'écart est de {decimal(sorted(SHIFT.values())[len(SHIFT) // 2], 2)} en médiane, et le plus fort "
                 f"concerne `{max(SHIFT, key=SHIFT.get)}` ({decimal(max(SHIFT.values()), 2)}). Les trajectoires de test s'arrêtent plus tôt : "
                 "leurs capteurs sont en moyenne moins dégradés, ce qui reflète l'âge et non un changement de distribution."),
          sub("Ce que l'EDA décide pour la suite"),
          table(["Constat", "Conséquence dans le projet"], [
              ("7 colonnes constantes", "Aucune information ; cause de l'échec de la régression linéaire (section 5). Conservées dans le contrat, ignorées par les arbres"),
              ("Capteurs 11, 04, 12, 07 fortement corrélés au RUL", "Attendu pour ce mode de panne ; `sensor_11` est aussi la variable la plus importante du GBT"),
              ("Paires de capteurs redondantes", "Modèles à base d'arbres préférés ; la régression linéaire exigerait une sélection de variables"),
              (f"{AT_CAP / EDA_TRAIN_ROWS * 100:.0f} % des lignes au plafond de 125", "Cible plafonnée justifiée ; erreur analysée par niveau de RUL"),
              ("Test plus jeune que l'entraînement", "Le score du test n'est pas directement comparable à celui de la validation (section 5)"),
          ], [175, 323]),
          Spacer(1, 4),
          para("Une corrélation forte ne suffit pas à désigner la variable la plus utile au modèle : `cycle` a une corrélation de "
               f"{decimal(EDA_CORR['cycle'], 2)} avec le RUL mais une importance de 21 % dans le GBT, contre 39 % pour `sensor_11`.", "SmallX"),
          PageBreak()]

story += [section("3. Architecture et lancement"), architecture_diagram(),
          sub("Rôle des conteneurs"),
          table(["Conteneur", "Rôle", "Version", "Ressources"], [
              ("`kafka`", "Reçoit et conserve les événements 7 jours ; mode KRaft, sans ZooKeeper", "3.8.1", "tas 512 Mo"),
              ("`namenode`", "Annuaire HDFS : sait où se trouve chaque bloc", "Hadoop 3.3.6", "tas 512 Mo"),
              ("`datanode-1`, `datanode-2`", "Stockent les blocs, chacun sur son volume ; chaque bloc existe deux fois", "Hadoop 3.3.6", "tas 384 Mo chacun"),
              ("`spark-master`", "Attribue les cœurs et la mémoire aux applications", "Spark 3.5.3", "384 Mo"),
              ("`spark-worker-1`, `spark-worker-2`", "Exécutent les tâches", "Spark 3.5.3", "2 cœurs, 1 Gio chacun"),
              ("`spark-archive`", "Driver de la voie froide : Kafka vers HDFS", "PySpark 3.5.3", "768 Mo"),
              ("`spark-inference`", "Driver de la voie chaude : Kafka vers PostgreSQL", "PySpark 3.5.3", "768 Mo"),
              ("`postgres`", "Prédictions, indicateurs et registre du modèle", "16", "cache 64 Mo"),
              ("`dashboard`", "Interface Streamlit ; lit uniquement PostgreSQL", "1.39.0", "-"),
          ], [125, 205, 78, 90]),
          sub("Choix techniques"),
          table(["Choix", "Raison"], [
              ("Kafka entre la source et Spark", "Découple la production de la consommation : deux jobs lisent le même flux à leur rythme, et le flux est rejouable pendant 7 jours"),
              ("Parquet dans HDFS", "Format en colonnes, compressé, avec schéma : Spark ne lit que les colonnes utiles"),
              ("Spark ML plutôt que XGBoost", "La fiche demande Spark ML ; `GBTRegressor` est de la même famille (gradient boosting) et le pipeline complet se recharge tel quel en streaming"),
              ("PostgreSQL", "Clé primaire et `ON CONFLICT` : écriture idempotente ; SQL simple pour le tableau de bord"),
              ("Clé Kafka = moteur", "Tous les cycles d'un moteur vont dans la même partition : leur ordre est garanti"),
          ], [140, 358]),
          PageBreak(),
          sub("Partage des ressources Spark"),
          para("Le cluster offre 4 cœurs. Chaque application en prend 2 (`spark.cores.max=2`), soit un exécuteur de 1 cœur "
               "et 450 Mo sur <b>chaque</b> worker. L'archive et l'inférence tournent ainsi en même temps, chacune "
               "répartie sur les deux workers. Un troisième job doit attendre : on arrête donc l'archive avant un "
               "entraînement."),
          figure("spark_master_2026-12-17.jpg", 450, "Figure 3. Interface du master Spark le 17 décembre 2026 : deux workers actifs, "
                 "quatre cœurs utilisés, archive et inférence en cours d'exécution."),
          sub("Guide de lancement"),
          table(["Étape", "Commande", "Vérification"], [
              ("1. Préparer", "Copier `.env.example` vers `.env`, placer les 3 fichiers dans `data/raw/`, puis `docker compose build`", "`docker compose config --quiet`"),
              ("2. Cluster", "`docker compose up -d`", "`docker compose ps` : services healthy"),
              ("3. Initialiser", "`docker compose run --rm spark-client bash scripts/bootstrap.sh --strict`", "Topic, dossiers HDFS et tables SQL créés"),
              ("4. Historique", "`docker compose --profile jobs up -d spark-archive`, puis `scripts/run_train_replay.sh`", "20 631 lignes dans Bronze"),
              ("5. Batch", "Arrêter l'archive, puis `scripts/run_batch.sh`", "Silver 20 631 lignes ; 164 indicateurs"),
              ("6. Modèle", "`spark-submit batch/train_models.py --version v001`", "Pipeline et manifeste dans HDFS"),
              ("7. Temps réel", "`docker compose --profile jobs --profile dashboard up -d`, puis `scripts/run_test_replay.sh`", "`localhost:8501` se met à jour"),
              ("8. Évaluer", "`scripts/run_evaluate.sh` (refuse un second passage)", "RMSE et MAE officiels"),
          ], [75, 275, 148]),
          Spacer(1, 6),
          para("Les scripts des étapes 4 à 8 se lancent dans le conteneur `spark-client` ; les commandes complètes sont dans "
               "le README. Prévoir 16 Go de RAM : les conteneurs de base occupent environ 3,3 Gio. Interfaces : Spark sur "
               "le port 8080, HDFS sur 9870, tableau de bord sur 8501. Les volumes gardent les données entre deux "
               "lancements ; l'option `-v` de `docker compose down` les effacerait."),
          PageBreak()]

story += [section("4. Analyse batch"),
          para("La voie froide suit trois niveaux, tous en Parquet dans HDFS. Chaque niveau peut être recalculé à partir du "
               "précédent."),
          table(["Niveau", "Contenu", "Job"], [
              ("Bronze", "Événements valides, tels que reçus, avec partition et offset Kafka ; partitionné par `source_split`", "`streaming/archive.py`"),
              ("Silver", "Train dédoublonné, trajectoires vérifiées, RUL calculé : 20 631 lignes", "`batch/prepare.py`"),
              ("Gold", "164 indicateurs Spark SQL, identifiés par une empreinte du contenu", "`batch/kpis.py`"),
          ], [60, 308, 130]),
          Spacer(1, 4),
          para("`batch/publish_kpis.py` copie ensuite Gold dans la table `batch_kpis`. L'identifiant de l'instantané est une "
               "empreinte SHA-256 des données : relancer le calcul sur les mêmes données remplace le même instantané, sans "
               "créer de doublon."),
          sub("Répartition des cycles d'entraînement par niveau de RUL"),
          bands_chart(),
          para("Seuls 10 % des cycles sont critiques (RUL de 20 ou moins). Le modèle voit donc beaucoup plus de moteurs "
               "sains que de moteurs proches de la panne, alors que ce sont ces derniers qui comptent pour le métier. C'est "
               "pourquoi la section 5 analyse l'erreur par niveau de RUL, et pas seulement en moyenne."),
          sub("L'usure est visible dans les capteurs"),
          Table([[sensor_chart("sensor_11", "sensor_11 : pression compresseur HP"),
                  sensor_chart("sensor_04", "sensor_04 : température turbine BP")]], colWidths=[249, 249],
                style=[("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0)]),
          para("Figure 4. Moyenne par bande de 50 cycles, 100 moteurs d'entraînement (indicateurs Gold).", "MutedX"),
          para("Les deux courbes montent régulièrement avec l'âge du moteur. La pression `sensor_11` passe de "
               f"{decimal(KPIS['sensor_11_mean', 'train:001'])} à {decimal(KPIS['sensor_11_mean', 'train:351'])}, et la "
               f"température `sensor_04` de {decimal(KPIS['sensor_04_mean', 'train:001'], 1)} à "
               f"{decimal(KPIS['sensor_04_mean', 'train:351'], 1)}. Les variations sont faibles (moins de 2 %) mais très "
               "régulières : c'est ce signal que le modèle exploite. Attention à la lecture des dernières bandes : seuls "
               "les moteurs les plus résistants les atteignent."),
          PageBreak()]

story += [section("5. Modélisation et évaluation"),
          sub("Protocole"),
          bullet("<b>Séparation par moteur, pas par ligne.</b> 80 moteurs servent à l'ajustement et 20 à la validation (graine 42). Mélanger "
                 "les lignes mettrait des cycles voisins d'un même moteur des deux côtés : le score serait faussement bon."),
          bullet("<b>Validation réaliste.</b> Chaque moteur de validation est observé à 60 %, 75 % et 90 % de sa vie, soit 60 points. "
                 "On reproduit la vraie question : où en est ce moteur, sans connaître la suite ?"),
          bullet("<b>Test officiel isolé.</b> Les 100 moteurs test ne servent ni au choix, ni au réglage. Ils ont été évalués une "
                 "seule fois, après le gel du modèle."),
          bullet("<b>Pipeline unique.</b> `Imputer`, `VectorAssembler` et modèle forment un seul `PipelineModel`. L'imputation est "
                 "apprise sur l'ajustement seulement, et la même préparation est appliquée en streaming."),
          sub("Comparaison des techniques (RMSE de validation, en cycles)"),
          hbar_chart([("Médiane (référence)", float(B0["rmse"])), ("Régression linéaire *", 25.886732759901875),
                      ("Forêt aléatoire", float(RF["rmse"])), ("GBT, meilleur réglage", float(GBT[0]["rmse"]))],
                     highlight=("GBT, meilleur réglage",)),
          Spacer(1, 6),
          table(["Technique", "Paramètres", "RMSE", "MAE", "R²"], [
              ("Référence : médiane", "105 cycles, apprise sur les 80 moteurs", decimal(B0["rmse"]), decimal(B0["mae"]), decimal(r2_of("B0"))),
              ("1. LinearRegression, 25 variables", "`regParam=0.1`", "10 366 296 (échec)", "8 591 059", "-1,7 x 10<super>11</super>"),
              ("1 bis. Idem, sans colonnes constantes *", "`regParam=0.1`, 18 variables", "25,89", "22,12", decimal(r2_of("M1bis"))),
              ("2. RandomForestRegressor", "50 arbres, profondeur 8", decimal(RF["rmse"]), decimal(RF["mae"]), decimal(r2_of("M2"))),
              ("3. GBTRegressor", "profondeur 5, 60 itérations, pas 0,05", decimal(GBT[0]["rmse"]), decimal(GBT[0]["mae"]), decimal(r2_of("M3", maxDepth=5, maxIter=60, stepSize=0.05))),
          ], [150, 135, 90, 58, 65]),
          Spacer(1, 4),
          para("Le <b>R²</b> (coefficient de détermination) compare l'erreur du modèle à celle d'une réponse constante égale à la "
               "moyenne : 1 est parfait, 0 ne fait pas mieux que la moyenne et une valeur négative fait pire. Les mêmes 60 points "
               "servent aux trois métriques, calculées avec `RegressionEvaluator` ; les RMSE et MAE retrouvent exactement celles de "
               "`comparison.csv`, ce qui prouve que ce sont les mêmes modèles."),
          Spacer(1, 6),
          para("<b>* Pourquoi la régression linéaire a échoué.</b> Lors de la comparaison initiale, son erreur dépassait dix millions. "
               "Le journal Spark donne la cause : <i>singular covariance matrix</i>. Les sept colonnes constantes rendent la "
               "matrice non inversible ; Spark bascule alors sur un solveur itératif (LBFGS), qui diverge. Un diagnostic "
               "relancé sur le cluster le 17 décembre, avec le même découpage, le confirme : sans ces colonnes, la RMSE tombe "
               "à 25,89. Le classement ne change pas. Les modèles à base d'arbres, eux, ignorent une colonne constante."),
          PageBreak(),
          sub("Réglage du modèle retenu (tuning)"),
          para("Nous avons choisi le GBT et fait varier trois paramètres : la profondeur des arbres, le nombre d'arbres "
               "(itérations) et le pas d'apprentissage, soit huit combinaisons."),
          table(["Profondeur", "Itérations", "Pas", "RMSE validation", "MAE validation", "R² validation"], [
              (json.loads(row["params"])["maxDepth"],
               json.loads(row["params"])["maxIter"],
               decimal(json.loads(row["params"])["stepSize"]),
               ("<b>%s</b> (retenu)" if row is GBT[0] else "%s") % decimal(row["rmse"]), decimal(row["mae"]),
               decimal(r2_of("M3", **json.loads(row["params"]))))
              for row in sorted(GBT, key=lambda item: (
                  json.loads(item["params"])["maxDepth"],
                  json.loads(item["params"])["maxIter"],
                  json.loads(item["params"])["stepSize"],
              ))
          ], [65, 65, 55, 115, 100, 98]),
          Spacer(1, 6),
          para("À profondeur et pas égaux, passer de 30 à 60 arbres améliore toujours le score. Les arbres de profondeur 5 "
               "font toujours mieux que ceux de profondeur 3. Le gagnant ne devance le second que de "
               f"{decimal(float(GBT[1]['rmse']) - float(GBT[0]['rmse']), 3)} cycle : sur 60 points, un écart aussi faible ne "
               "permet pas de conclure. Le choix du GBT est argumenté, celui du pas l'est beaucoup moins."),
          sub("Résultat sur le test officiel NASA"),
          table(["Évaluation", "RMSE", "MAE", "R²", "Points"], [
              ("Validation", decimal(GBT[0]["rmse"]), decimal(GBT[0]["mae"]), decimal(r2_of("M3", maxDepth=5, maxIter=60, stepSize=0.05)), "60 (20 moteurs, 3 instants)"),
              ("<b>Test officiel, GBT v001</b>", f"<b>{decimal(TEST_RMSE)}</b>", f"<b>{decimal(TEST_MAE)}</b>", f"<b>{decimal(TEST_R2)}</b>", "100 moteurs, dernier cycle observé"),
              ("Test officiel, médiane", decimal(MEDIAN_RMSE), decimal(mae([(t, 105.0) for t, _ in TEST])), decimal(TEST_R2_MEDIAN), "Les mêmes 100 moteurs"),
          ], [150, 60, 60, 60, 168]),
          Spacer(1, 6),
          para(f"Le modèle divise l'erreur de la référence par {decimal(MEDIAN_RMSE / TEST_RMSE, 1)} et explique "
               f"{TEST_R2 * 100:.0f} % de la variance (R² de {decimal(TEST_R2)}). L'erreur est de 10 cycles ou moins pour {WITHIN[10]} "
               f"moteurs sur 100, et de 20 ou moins pour {WITHIN[20]}. Le test donne un meilleur score que la validation, ce qui "
               "peut surprendre. L'explication la plus probable est la composition des deux échantillons : 67 moteurs test "
               "sur 100 ont plus de 50 cycles restants, souvent près du plafond, alors que la validation vise la fin de vie."),
          para(f"<b>Lecture du R².</b> Il vaut {decimal(TEST_R2)} sur le test mais seulement "
               f"{decimal(r2_of('M3', maxDepth=5, maxIter=60, stepSize=0.05))} sur la validation, alors que la RMSE est du même ordre "
               "(17 et 22 cycles). La raison est que le R² dépend de la dispersion de la cible : l'écart type du RUL est de "
               f"{decimal(VALIDATION_STD, 1)} cycles sur les 60 points de validation, tous pris entre 60 % et 90 % de la vie, contre "
               f"{decimal(TEST_STD, 1)} sur les 100 moteurs de test, qui vont du début à la fin de vie. Une même erreur de 20 cycles "
               "donne donc un R² plus faible sur un échantillon homogène. Le R² ne remplace pas la RMSE : il sert à situer "
               "un modèle par rapport à la réponse « la moyenne », et la médiane (R² négatif sur le test) en est le contre-exemple. "
               "Il ne dit pas non plus si l'erreur est petite près de la panne, d'où le tableau suivant."),
          KeepTogether([scatter_chart(),
                        para("Figure 5. RUL prédit et RUL réel pour les 100 moteurs du test officiel.", "MutedX")]),
          sub("L'erreur est-elle acceptable là où elle compte ?"),
          table(["RUL réel", "Moteurs", "RMSE", "MAE", "Erreur moyenne signée"], [
              (label, len(pairs), decimal(rmse(pairs)), decimal(mae(pairs)),
               ("+" if sum(p - t for t, p in pairs) > 0 else "-")
               + decimal(abs(sum(p - t for t, p in pairs)) / len(pairs)))
              for label, pairs in zip(("0 à 20 (critique)", "21 à 50 (à surveiller)", "51 à 125 (sain)"), BY_BAND)
          ], [150, 70, 70, 70, 138]),
          Spacer(1, 6),
          para("L'erreur absolue est la plus faible près de la panne, ce qui est le comportement voulu. Mais l'erreur signée y est "
               "positive : le modèle est en moyenne un peu <b>optimiste</b> quand le moteur est usé. Pour la maintenance, c'est "
               "le mauvais côté."),
          para("En traduisant les RUL en états, on obtient la lecture suivante. La tâche reste une régression ; ce tableau sert "
               "uniquement à interpréter les alertes."),
          table(["État réel", "Prédit CRITICAL", "Prédit WARNING", "Prédit HEALTHY", "Total"], [
              (name, *row, sum(row)) for name, row in zip(("CRITICAL", "WARNING", "HEALTHY"), CONFUSION)
          ], [110, 105, 105, 105, 73]),
          Spacer(1, 6),
          para(f"Sur 16 moteurs réellement critiques, {CONFUSION[0][0]} sont classés CRITICAL et {CONFUSION[0][1]} WARNING : "
               f"{CONFUSION[0][0] + CONFUSION[0][1]} sur 16 déclenchent donc une alerte. <b>Un seul est manqué</b>, le moteur 41 : "
               f"RUL réel de 18 cycles, prédit à 62. Sur les {sum(row[0] for row in CONFUSION)} alertes critiques émises, "
               f"{CONFUSION[0][0]} sont justes. Une réponse simple, en exploitation, serait de relever le seuil critique pour "
               "échanger quelques fausses alertes contre moins de pannes manquées."),
          sub("Ce que le modèle utilise"),
          KeepTogether([hbar_chart([(name, value * 100) for name, value in IMPORTANCES[:8]], label_width=100, places=1),
                        para("Figure 6. Importance des huit premières variables du modèle v001, en % du total (lue dans le modèle sauvegardé).", "MutedX")]),
          para("`sensor_11`, la pression en sortie du compresseur haute pression, pèse 39 % à lui seul. C'est cohérent avec le "
               "mode de panne simulé dans FD001, la dégradation de ce compresseur. L'âge (`cycle`) vient ensuite avec 21 %. "
               "Les sept colonnes constantes ont une importance nulle."),
          sub("Version sauvegardée"),
          para("Le meilleur réglage est réentraîné sur les 100 moteurs d'entraînement, puis enregistré dans "
               "`/smartpredict/models/rul_pipeline/v001/`. Un manifeste JSON l'accompagne : algorithme, paramètres, graine, "
               "empreinte du fichier d'entraînement et empreinte de la liste des 25 variables. Une version publiée n'est jamais "
               "écrasée."),
          PageBreak()]

story += [section("6. Streaming et restitution"),
          para("Deux requêtes Structured Streaming lisent le même topic, chacune avec son propre checkpoint. Elles sont "
               "indépendantes : arrêter l'une n'affecte pas l'autre."),
          table(["", "Voie froide : archive_v1", "Voie chaude : inference_v1"], [
              ("Destination", "Parquet dans HDFS (Bronze)", "PostgreSQL, table `predictions`"),
              ("Déclenchement", "Toutes les 10 s, 5 000 événements au plus", "Toutes les 5 s, 2 000 événements au plus"),
              ("Premier démarrage", "`earliest` : tout l'historique du topic", "`latest` : nouveaux événements seulement"),
              ("Garantie", "Exactement une fois, par le checkpoint et le sink fichier", "Au moins une fois + UPSERT : pas de doublon en base"),
          ], [90, 204, 204]),
          sub("Une prédiction, étape par étape"),
          bullet("<b>Au démarrage</b>, le job lit le manifeste, compare l'empreinte des 25 variables à celle du contrat, puis charge le "
                 "`PipelineModel` une seule fois. En cas d'écart, il s'arrête avec un message clair."),
          bullet("<b>Validation</b> : chaque message est converti en colonnes et vérifié ; les rejets sont comptés."),
          bullet("<b>Prédiction</b> : `model.transform()` s'exécute sur les workers. Le résultat est ramené entre 0 et 125, puis traduit en état."),
          bullet("<b>Écriture</b> : `foreachBatch` écrit chaque partition dans une transaction, avec `ON CONFLICT (run_id, event_id, "
                 "model_version) DO UPDATE`. Si la base est indisponible, le micro-lot échoue et Spark le rejoue."),
          sub("Délai observé"),
          table(["Scénario", "Médiane", "95e centile", "Maximum"], [
              ("Flux régulier : 100 moteurs, 2 cycles/s (17 décembre)", "4,2 s", "6,4 s", "9,2 s"),
              ("Rafale : 13 096 événements d'un coup (21 novembre)", "18,1 s", "31,6 s", "31,9 s"),
          ], [275, 70, 80, 73]),
          Spacer(1, 6),
          para("Le délai va de la publication dans Kafka au calcul de la prédiction. En régime régulier, il correspond surtout à "
               "l'attente du prochain déclenchement, toutes les 5 secondes. En rafale, les événements font la queue, car un "
               "micro-lot en prend 2 000 au plus. Pour un moteur dont un cycle est un vol, quelques secondes sont sans effet."),
          PageBreak(),
          sub("Vérification de la reprise"),
          table(["Essai", "Action", "Constat"], [
              ("Arrêt de l'inférence", "Job arrêté, 126 événements publiés, job relancé", "126 prédictions après reprise : aucune perte"),
              ("Rejeu du même run", "80 événements renvoyés avec le même `run_id`", "Toujours 13 096 lignes : aucun doublon"),
              ("Redémarrage de l'archive", "Relance sur le checkpoint existant", "Les 20 837 anciens événements ne sont pas relus"),
              ("Base arrêtée", "PostgreSQL arrêté puis relancé", "Message clair sur le tableau de bord, retour automatique"),
              ("Cluster arrêté plus de 3 semaines", "Relance complète le 17 décembre", "Reprise au micro-lot 13, données intactes ; les mêmes 13 096 mesures redonnent exactement les mêmes prédictions"),
              ("Messages invalides", "Champ en trop, label vide, fuseau non UTC (4 cas)", "4 reçus, 4 rejetés dans chaque job"),
          ], [120, 180, 198]),
          Spacer(1, 6),
          para("Le long arrêt illustre l'intérêt de la voie froide : Kafka avait supprimé ses messages au bout de 7 jours, comme "
               "prévu, mais l'historique complet était toujours dans HDFS. Deux scénarios n'ont pas été testés en conditions "
               "réelles : l'arrêt de Kafka, et celui de PostgreSQL <i>pendant</i> une écriture de l'inférence. La logique de "
               "reprise de cette écriture est couverte par des tests unitaires."),
          sub("Tableau de bord"),
          figure("dashboard_2026-12-17.jpg", 285, "Figure 7. Tableau de bord après le flux du 17 décembre : 100 moteurs suivis, 12 critiques, "
                 "16 à surveiller. Le moteur 49 est sélectionné : son RUL estimé chute nettement en fin de trajectoire."),
          PageBreak()]

story += [section("7. Bilan : difficultés, solutions et limites"),
          table(["Difficulté rencontrée", "Solution"], [
              ("Le contrôle de santé du master Spark échouait toujours", "L'image utilise `dash`, qui ne connaît pas `/dev/tcp` : contrôle réécrit avec `bash` et le nom d'hôte du master"),
              ("L'archive et l'inférence ne tournaient pas ensemble : la première prenait tous les cœurs", "2 cœurs par worker et exécuteurs de 450 Mo, le minimum accepté par Spark"),
              ("L'enregistrement des métadonnées du modèle échouait après l'entraînement", "Conversion des données en `bytearray` pour l'API Hadoop"),
              ("Des champs interdits passaient inaperçus, car `from_json` ignore les clés inconnues", "Comparaison de la liste exacte des clés du message brut"),
              ("Une prédiction infinie aurait été ramenée à 125, donc affichée comme saine", "Toute valeur non finie fait échouer le micro-lot"),
              ("Les tests Spark étaient ignorés, même dans le conteneur", "Chemins PySpark corrigés : 115 tests réussis, 0 ignoré"),
              ("La régression linéaire divergeait", "Cause identifiée : sept colonnes constantes (section 5)"),
          ], [235, 263]),
          sub("Limites"),
          bullet("<b>Données simulées</b>, une seule condition de vol et un seul mode de panne : le score ne se transpose pas à un vrai moteur."),
          bullet("<b>Chaque cycle est prédit isolément.</b> Le modèle ne voit pas la tendance récente des capteurs."),
          bullet("<b>Validation réduite</b> à 60 points : elle départage mal des réglages proches."),
          bullet("<b>Cluster simulé</b> sur un seul PC, avec un seul broker Kafka : la panne de la machine arrête tout."),
          bullet("<b>Conflits entre micro-lots</b> : deux mesures contradictoires d'un même événement sont détectées dans un même lot et "
                 "dans Silver, mais pas d'un lot d'inférence à l'autre."),
          sub("Améliorations possibles"),
          bullet("Ajouter des moyennes glissantes par moteur, calculées de la même façon en batch et en streaming."),
          bullet("Retirer les colonnes constantes et passer à une validation croisée par moteur."),
          bullet("Pénaliser davantage les erreurs optimistes, plus dangereuses pour la sécurité."),
          bullet("Passer à trois brokers Kafka et traiter les autres sous-ensembles C-MAPSS (FD002 à FD004)."),
          PageBreak()]

story += [section("8. Contributions individuelles"),
          para("La fiche prévoit quatre étudiants ; ce projet a été réalisé à deux. Chacun a développé ses lots sur ses propres "
               "branches, et chaque <i>pull request</i> a été relue par l'autre avant fusion."),
          table(["Domaine", "Mohammed Reda Zelmati", "Ayman El Baida"], [
              ("Données et contrats", "Contrat de l'événement et des 25 variables ; contrôle des fichiers NASA ; fiche de données", "Lecteur strict des fichiers ; application du contrat dans le producteur et dans Spark"),
              ("Infrastructure", "Schéma et requêtes PostgreSQL", "Docker Compose, images, Kafka, HDFS, Spark, initialisation, réglage des ressources"),
              ("Ingestion et voie froide", "Silver, contrôles de qualité, indicateurs Spark SQL, publication en base", "Producteur Kafka, scripts de replay, archive Bronze"),
              ("Machine learning", "Découpage, candidats, tuning, sauvegarde du modèle et évaluation", "Exécution sur le cluster, diagnostic de la régression linéaire, analyse des erreurs et des importances"),
              ("Voie chaude", "Requêtes SQL de lecture", "Job d'inférence, contrôle du manifeste, écriture idempotente, reprise"),
              ("Restitution", "Tableau de bord Streamlit", "Conteneur du tableau de bord, essais de coupure de la base"),
              ("Tests", "Contrat d'événement, cible RUL, découpage ML", "Producteur, parseur, écriture, essais complets sur le cluster"),
              ("Documentation", "README, matrice de validation, première version du rapport", "Runbook, versions, preuves d'exécution, version finale du rapport"),
              ("Livrables GitHub", "PR #1 à #5 ; relecture des PR #6 à #8", "PR #6 à #8 ; relecture des PR #1 à #5"),
          ], [98, 200, 200]),
          Spacer(1, 6),
          para("<b>Tâches communes.</b> Définition du contrat d'événement et des tables SQL, branche d'intégration, relectures "
               "croisées et préparation de la démonstration. Le cluster complet a été exécuté sur le PC d'Ayman ; le PC de Reda "
               "manquait de mémoire et a servi aux vérifications locales."),
          sub("Conclusion"),
          para("SmartPredict relie un flux Kafka, une archive HDFS, un modèle Spark ML, une base PostgreSQL et un tableau de bord sur "
               f"un cluster distribué. Le modèle prédit la durée de vie restante avec une erreur moyenne de {decimal(TEST_MAE)} cycles sur le "
               "test officiel, et 15 des 16 moteurs critiques déclenchent une alerte. Le système reprend après un arrêt sans perte "
               "ni doublon. Le projet nous a surtout appris que la fiabilité vient des contrats entre composants, des checkpoints "
               "et des écritures idempotentes autant que du modèle lui-même."),
          sub("Références"),
          para("[1] Pr. El Ghali Btihal, <i>Fiche de projet : Pipeline Big Data de bout en bout</i>, version 2026. "
               "[2] A. Saxena, K. Goebel, D. Simon, N. Eklund, <i>Damage Propagation Modeling for Aircraft Engine "
               "Run-to-Failure Simulation</i>, PHM 2008. [3] NASA Prognostics Data Repository, miroir PHM Society : "
               "https://data.phmsociety.org/nasa/. [4] Dépôt du projet : "
               "https://github.com/MohammedRedaZelmati/PredictMaint ; exports et journaux dans `docs/evidence/`.", "SmallX")]


def main():
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(
        str(OUTPUT), pagesize=A4, leftMargin=48, rightMargin=48,
        topMargin=53, bottomMargin=52, title="SmartPredict - Pipeline Big Data de bout en bout",
        author="Mohammed Reda Zelmati, Ayman El Baida",
    )
    doc.build(story, onFirstPage=page_decoration, onLaterPages=page_decoration)
    print(OUTPUT)


if __name__ == "__main__":
    main()
