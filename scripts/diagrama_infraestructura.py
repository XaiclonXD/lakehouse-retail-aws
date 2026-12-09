"""Dibuja docs/img/arquitectura-infraestructura.png, el diagrama de infraestructura de
docs/architecture.md, con los íconos oficiales de AWS (AWS Architecture Icons) que trae el paquete
`diagrams`, más los de GitHub Actions, Terraform, PostgreSQL (Neon) y Vercel del mismo paquete.
Google Drive no tiene ícono ahí: va como recuadro con su nombre.

    pip install diagrams pillow
    python3 scripts/diagrama_infraestructura.py

No usa Graphviz: la posición de cada elemento está fija aquí. Si cambia la infraestructura, se
cambia la lista de nodos y flechas de abajo y se vuelve a correr.
"""
import os
import pathlib
from itertools import pairwise

import diagrams
from PIL import Image, ImageDraw, ImageFont

RESOURCES = pathlib.Path(diagrams.__file__).parent.parent / "resources"
OUT = pathlib.Path(__file__).resolve().parents[1] / "docs/img/arquitectura-infraestructura.png"
FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
FONT_BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"

S = 2                    # escala: se dibuja en coordenadas lógicas y se guarda al doble
W, H = 2300, 1130        # lienzo lógico
ICON = 58

INK, MUTED, LINE = "#1f2933", "#52606d", "#3e4c59"
AWS_ORANGE, AWS_BG = "#ff9900", "#fffaf2"


def font(size, bold=False):
    return ImageFont.truetype(FONT_BOLD if bold else FONT, size * S)


img = Image.new("RGB", (W * S, H * S), "white")
draw = ImageDraw.Draw(img)


def xy(*points):
    return [p * S for p in points]


def zone(x0, y0, x1, y1, title, fill, outline, dashed=False):
    draw.rounded_rectangle(xy(x0, y0, x1, y1), radius=14 * S, fill=fill, outline=outline,
                           width=2 * S if not dashed else S)
    draw.text(xy(x0 + 14, y0 + 8), title, font=font(15, True), fill=outline)


def text_center(x, y, text, size=13, bold=False, color=INK):
    f = font(size, bold)
    for i, line in enumerate(text.split("\n")):
        w = draw.textlength(line, font=f) / S
        draw.text(xy(x - w / 2, y + i * (size + 4)), line, font=f, fill=color)


def node(x, y, icon, label, sub=""):
    """Ícono centrado en (x, y) con su etiqueta debajo."""
    path = RESOURCES / icon
    im = Image.open(path).convert("RGBA").resize((ICON * S, ICON * S), Image.LANCZOS)
    img.paste(im, (int((x - ICON / 2) * S), int((y - ICON / 2) * S)), im)
    text_center(x, y + ICON / 2 + 6, label, 13, True)
    if sub:
        text_center(x, y + ICON / 2 + 24, sub, 11, color=MUTED)


def box(x, y, w, h, label, sub="", fill="#e6f0ff", outline="#3b6fd8"):
    draw.rounded_rectangle(xy(x - w / 2, y - h / 2, x + w / 2, y + h / 2), radius=8 * S,
                           fill=fill, outline=outline, width=2 * S)
    text_center(x, y - (14 if sub else 8), label, 14, True)
    if sub:
        text_center(x, y + 4, sub, 11, color=MUTED)


def arrow(points, label="", dashed=False, label_at=0, offset=(0, -18), color=LINE):
    """Polilínea con punta de flecha en el último punto; label junto al tramo label_at."""
    pts = [(px * S, py * S) for px, py in points]
    for (ax, ay), (bx, by) in pairwise(pts):
        if dashed:
            length = ((bx - ax) ** 2 + (by - ay) ** 2) ** 0.5
            steps = int(length // (10 * S))
            for i in range(0, steps, 2):
                t0, t1 = i / steps, min((i + 1) / steps, 1)
                draw.line([(ax + (bx - ax) * t0, ay + (by - ay) * t0),
                           (ax + (bx - ax) * t1, ay + (by - ay) * t1)], fill=color, width=2 * S)
        else:
            draw.line([(ax, ay), (bx, by)], fill=color, width=2 * S)
    (ax, ay), (bx, by) = pts[-2], pts[-1]
    length = max(((bx - ax) ** 2 + (by - ay) ** 2) ** 0.5, 1)
    ux, uy = (bx - ax) / length, (by - ay) / length
    size = 10 * S
    left = (bx - ux * size - uy * size * 0.55, by - uy * size + ux * size * 0.55)
    right = (bx - ux * size + uy * size * 0.55, by - uy * size - ux * size * 0.55)
    draw.polygon([(bx, by), left, right], fill=color)
    if label:
        (sx, sy), (ex, ey) = points[label_at], points[label_at + 1]
        text_center((sx + ex) / 2 + offset[0], (sy + ey) / 2 + offset[1], label, 11, color=MUTED)


# ------------------------------------------------------------------------------------- zonas --
draw.text(xy(30, 18), "Lakehouse retail: infraestructura (un ambiente: dev o prod)", font=font(22, True), fill=INK)

zone(30, 260, 290, 830, "Fuentes", "#f5f7fa", "#7b8794")
zone(320, 60, 1910, 1100, "AWS  ·  us-east-2  ·  Terraform", AWS_BG, AWS_ORANGE)
zone(340, 95, 1890, 225, "Orquestación", "#fff3e0", "#d97706")
zone(520, 270, 1460, 820, "S3 bucket-lakehouse  ·  tablas Iceberg en el Glue Data Catalog", "#f0f7ff", "#2f6fbf")
zone(1490, 270, 1890, 820, "Serving y API", "#f3f0ff", "#6b4fbb")
zone(340, 860, 1890, 1085, "Transversal", "#f7f7f7", "#7b8794")
zone(1940, 260, 2270, 830, "Fuera de AWS", "#f5f7fa", "#7b8794")
zone(30, 860, 290, 1085, "CI/CD", "#f5f7fa", "#7b8794")

# ------------------------------------------------------------------------------------ nodos --
box(160, 400, 200, 74, "Google Drive", "lotes CSV/JSONL/xlsx\ny catálogos", fill="#eef7ee", outline="#2e8b57")
node(160, 640, "onprem/database/postgresql.png", "Neon proyecto 1", "OLTP · esquema retail")

node(430, 400, "aws/compute/lambda.png", "ingest_drive", "Lambda · cursor de Drive")
node(430, 640, "aws/analytics/glue.png", "extract_neon", "Glue · JDBC → Parquet")

layers = [(600, "landing", "archivos crudos\npor ingest_date"), (820, "bronze", "Iceberg · texto\n+ control"),
          (1040, "silver", "Iceberg · tipado\nlimpio, sin duplicados"), (1260, "gold", "Iceberg · estrella\n+ agregados")]
for x, name, sub in layers:
    box(x, 400, 140, 92, name, sub)
for x, name in [(710, "to_bronze"), (930, "to_silver"), (1150, "to_gold")]:
    node(x, 520, "aws/analytics/glue.png", name, "Glue 6.0")
node(600, 640, "aws/compute/lambda.png", "xlsx_to_csv", "Lambda · evento S3")
node(860, 700, "aws/analytics/glue-data-catalog.png", "Glue Data Catalog", "bronze_ · silver_ · gold_<env>")
node(1180, 700, "aws/analytics/athena.png", "Athena", "consultas y fact_ventas")
node(1418, 310, "aws/storage/simple-storage-service-s3.png", "", "")

node(1590, 400, "aws/analytics/glue.png", "load_serving", "Glue · JDBC")
node(1790, 560, "aws/compute/lambda.png", "api_kpis", "Lambda · pg8000")
node(1790, 740, "aws/network/api-gateway.png", "API Gateway", "HTTP API · CORS · throttling")

node(2105, 400, "onprem/database/postgresql.png", "Neon proyecto 2", "dw · ramas main (prod) y dev")
node(2105, 740, "programming/framework/vercel.png", "Tablero (front)", "Vercel")

node(560, 150, "aws/integration/step-functions.png", "Step Functions", "lakehouse-pipeline-<env>")
node(1180, 150, "aws/database/dynamodb.png", "DynamoDB", "estado de corridas y cursor")

node(450, 960, "aws/security/secrets-manager.png", "Secrets Manager", "Neon, GCP: escritura única")
node(700, 960, "aws/management/cloudwatch.png", "CloudWatch", "logs · métricas · tablero")
node(950, 960, "aws/cost/budgets.png", "Budgets", "alertas 10 y 20 USD")
node(1200, 960, "aws/security/identity-and-access-management-iam.png", "IAM", "un rol por servicio")
node(1450, 960, "aws/storage/simple-storage-service-s3.png", "S3 bucket-scripts", "scripts de Glue, JAR")
node(1700, 960, "aws/analytics/glue-crawlers.png", "Crawlers", "uno por capa (manual)")

node(95, 960, "onprem/ci/github-actions.png", "GitHub", "Actions")
node(225, 960, "onprem/iac/terraform.png", "Terraform", "plan / apply")

# ---------------------------------------------------------------------------------- flechas --
arrow([(260, 400), (400, 400)], "Drive API")
arrow([(460, 400), (530, 400)])
arrow([(190, 640), (400, 640)], "JDBC + TLS")
arrow([(460, 640), (490, 640), (490, 430), (530, 430)])
arrow([(600, 446), (600, 610)], "evento\n.xlsx", offset=(-34, -10))
arrow([(620, 610), (620, 446)], "CSV", offset=(30, 0))
for a, j, b in [(670, 710, 750), (890, 930, 970), (1110, 1150, 1190)]:
    arrow([(a, 400), (j - 30, 400), (j - 30, 500)], color="#2f6fbf")
    arrow([(j + 30, 500), (j + 30, 400), (b, 400)], color="#2f6fbf")
arrow([(1330, 400), (1560, 400)], "dimensiones,\nmetas y agregados", offset=(-50, 10))
arrow([(1620, 400), (2075, 400)], "JDBC + TLS\nswap atómico del dw", offset=(-30, -40))
arrow([(1790, 710), (1790, 632)])
arrow([(1820, 560), (2105, 560), (2105, 486)], "lee con api_lectura · TLS", offset=(-20, -18))
arrow([(2075, 740), (1820, 740)], "HTTPS GET /kpis/*")
arrow([(1150, 700), (890, 700)], "lee las tablas\npor el catálogo", dashed=True, offset=(0, -40))
arrow([(590, 150), (1150, 150)], "registra RUN y TASK", offset=(0, -18))
arrow([(531, 150), (470, 150), (470, 250), (990, 250), (990, 268)], "invoca y espera (.sync): ingest_drive, extract_neon, to_bronze, "
      "to_silver, to_gold, load_serving", dashed=True, label_at=2, offset=(260, -14))
arrow([(255, 960), (340, 960)], "OIDC")
OUT.parent.mkdir(parents=True, exist_ok=True)
img.save(OUT, optimize=True)
print(f"{OUT} ({os.path.getsize(OUT) // 1024} KB)")
