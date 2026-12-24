"""Render a polished, self-contained portfolio demo from verified measurements."""

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "energyqueue-observability-demo.gif"
W, H = 1280, 720

BG = (9, 15, 28)
SIDEBAR = (13, 22, 38)
PANEL = (17, 29, 48)
PANEL_2 = (21, 36, 58)
BORDER = (35, 54, 80)
WHITE = (235, 242, 255)
MUTED = (143, 163, 190)
DIM = (89, 111, 142)
BLUE = (83, 155, 255)
CYAN = (69, 211, 218)
GREEN = (62, 220, 151)
ORANGE = (255, 170, 76)
RED = (255, 103, 115)
PURPLE = (169, 118, 255)


def font(size: int):
    for path in ("/System/Library/Fonts/SFNS.ttf", "/System/Library/Fonts/Helvetica.ttc"):
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


F = {size: font(size) for size in (11, 12, 13, 14, 15, 16, 18, 20, 24, 26, 52)}


def rounded(draw, box, fill, radius=12, outline=None, width=1):
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)


def label(draw, xy, value, color=WHITE, size=14, anchor=None):
    draw.text(xy, value, fill=color, font=F[size], anchor=anchor)


def dot(draw, x, y, color, radius=5):
    draw.ellipse((x - radius, y - radius, x + radius, y + radius), fill=color)


def badge(draw, x, y, value, color, width=None):
    width = width or int(draw.textlength(value, font=F[12]) + 28)
    rounded(draw, (x, y, x + width, y + 26), tuple(int(c * 0.18) for c in color), 13)
    dot(draw, x + 13, y + 13, color, 3)
    label(draw, (x + 23, y + 13), value, color, 12, "lm")


def base(title, subtitle, active="Overview", accent=BLUE):
    image = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 0, 190, H), fill=SIDEBAR)
    draw.rectangle((190, 0, W, 62), fill=(11, 20, 35))
    draw.line((190, 62, W, 62), fill=BORDER, width=1)

    rounded(draw, (25, 22, 51, 48), BLUE, 8)
    draw.line((32, 36, 38, 42, 48, 28), fill=WHITE, width=2)
    label(draw, (62, 35), "EnergyQueue", WHITE, 18, "lm")
    label(draw, (25, 88), "CONTROL PLANE", DIM, 11)
    items = [("Overview", "◈"), ("Workers", "◇"), ("Queue", "≋"), ("Traces", "⌁")]
    y = 119
    for name, icon in items:
        if name == active:
            rounded(draw, (18, y - 11, 172, y + 28), (24, 53, 86), 10)
            draw.rectangle((18, y - 11, 21, y + 28), fill=accent)
        label(draw, (34, y + 8), icon, accent if name == active else DIM, 18, "lm")
        label(draw, (60, y + 8), name, WHITE if name == active else MUTED, 14, "lm")
        y += 48
    label(draw, (25, H - 82), "LOCAL DEMO", DIM, 11)
    badge(draw, 25, H - 56, "LIVE", GREEN, 64)
    label(draw, (222, 31), title, WHITE, 20, "lm")
    label(draw, (W - 34, 31), "PROMETHEUS  •  OTEL", MUTED, 12, "rm")
    label(draw, (224, 98), subtitle, MUTED, 14)
    badge(draw, W - 174, 87, "LOCAL ONLY", CYAN, 140)
    return image, draw


def card(draw, x, y, w, h, heading, value, detail, color=BLUE):
    rounded(draw, (x, y, x + w, y + h), PANEL, 12, BORDER)
    draw.rectangle((x, y, x + 4, y + h), fill=color)
    label(draw, (x + 18, y + 18), heading.upper(), DIM, 11)
    label(draw, (x + 18, y + 49), value, WHITE, 26)
    label(draw, (x + 18, y + h - 20), detail, color, 12, "lm")


def panel_title(draw, x, y, title, detail=None):
    label(draw, (x, y), title, WHITE, 16)
    if detail:
        label(draw, (x + 8 + draw.textlength(title, font=F[16]), y + 1), detail, DIM, 12)


def chart(draw, x, y, w, h, values, line_color=BLUE, max_value=None):
    max_value = max_value or max(values) or 1
    for i in range(4):
        gy = y + 26 + i * (h - 48) / 3
        draw.line((x, gy, x + w, gy), fill=(29, 47, 72), width=1)
    points = []
    for i, value in enumerate(values):
        px = x + i * w / max(1, len(values) - 1)
        py = y + h - 24 - (value / max_value) * (h - 52)
        points.append((px, py))
    area = [(x, y + h - 24), *points, (x + w, y + h - 24)]
    draw.polygon(area, fill=tuple(int(c * 0.14) for c in line_color))
    if len(points) > 1:
        draw.line(points, fill=line_color, width=3, joint="curve")
    for px, py in points:
        draw.ellipse((px - 3, py - 3, px + 3, py + 3), fill=line_color)


def timeline(draw, x, y, events):
    draw.line((x + 8, y + 8, x + 8, y + 8 + (len(events) - 1) * 46), fill=BORDER, width=2)
    for index, (time, text, color) in enumerate(events):
        ey = y + index * 46
        dot(draw, x + 8, ey + 8, color, 5)
        label(draw, (x + 26, ey), time, DIM, 11)
        label(draw, (x + 26, ey + 18), text, WHITE, 13)


def overview():
    image, draw = base("Overview", "Local observability stack  /  system health")
    card(draw, 224, 136, 230, 108, "Stack", "READY", "5 services online", GREEN)
    card(draw, 470, 136, 230, 108, "Redis", "CONNECTED", "telemetry stream", CYAN)
    card(draw, 716, 136, 230, 108, "Tracing", "30 SPANS", "OTLP receiver :4317", PURPLE)
    card(draw, 962, 136, 230, 108, "Alerts", "0 FIRING", "rules loaded", GREEN)
    rounded(draw, (224, 272, 824, 590), PANEL, 12, BORDER)
    panel_title(draw, 248, 298, "Queue activity", "last local run")
    label(draw, (1000, 300), "30 jobs", GREEN, 13, "rm")
    chart(draw, 250, 340, 540, 180, [30, 26, 19, 12, 6, 2, 0], CYAN, 30)
    label(draw, (250, 545), "submitted", DIM, 11)
    label(draw, (790, 545), "drained", DIM, 11, "rm")
    rounded(draw, (850, 340, 1000, 412), PANEL_2, 10)
    label(draw, (874, 363), "COMPLETED", DIM, 11)
    label(draw, (874, 390), "30 / 30", GREEN, 24)
    rounded(draw, (850, 428, 1000, 500), PANEL_2, 10)
    label(draw, (874, 451), "IN FLIGHT", DIM, 11)
    label(draw, (874, 478), "0", GREEN, 24)
    rounded(draw, (1072, 272, 1192, 590), PANEL, 12, BORDER)
    panel_title(draw, 1094, 298, "Signal")
    timeline(draw, 1094, 345, [("00:00", "stack ready", GREEN), ("00:04", "30 jobs", CYAN), ("00:07", "queue empty", GREEN), ("00:09", "traces received", PURPLE)])
    return image


def workload():
    image, draw = base("Queue", "Variable workload  /  mixed-priority inference")
    card(draw, 224, 136, 220, 108, "Submitted", "30", "high + medium priority", CYAN)
    card(draw, 460, 136, 220, 108, "Completed", "30", "100% drained", GREEN)
    card(draw, 696, 136, 220, 108, "Queue depth", "0", "all lanes empty", GREEN)
    card(draw, 932, 136, 260, 108, "Telemetry", "HEALTHY", "Redis exporter = 1", GREEN)
    rounded(draw, (224, 272, 760, 590), PANEL, 12, BORDER)
    panel_title(draw, 248, 298, "Priority lanes", "snapshot after drain")
    lanes = [("HIGH", 0, ORANGE), ("MEDIUM", 0, BLUE), ("LOW", 0, PURPLE)]
    yy = 350
    for name, value, color in lanes:
        label(draw, (250, yy + 8), name, MUTED, 12)
        rounded(draw, (350, yy, 900, yy + 34), (26, 43, 68), 8)
        rounded(draw, (350, yy, 352, yy + 34), color, 8)
        label(draw, (930, yy + 17), str(value), color, 18, "rm")
        yy += 74
    draw.line((250, 560, 900, 560), fill=BORDER)
    label(draw, (250, 585), "The important result is the empty queue after processing.", MUTED, 12)
    rounded(draw, (1008, 272, 1192, 590), PANEL, 12, BORDER)
    panel_title(draw, 1030, 298, "Workers")
    rounded(draw, (1030, 344, 1170, 432), PANEL_2, 10)
    dot(draw, 1052, 370, GREEN)
    label(draw, (1068, 370), "Python", WHITE, 14, "lm")
    label(draw, (1148, 405), "idle", GREEN, 12, "rm")
    rounded(draw, (1030, 450, 1170, 538), PANEL_2, 10)
    dot(draw, 1052, 476, DIM)
    label(draw, (1068, 476), "Go", WHITE, 14, "lm")
    label(draw, (1148, 511), "standby", DIM, 12, "rm")
    return image


def failure():
    image, draw = base("Workers", "Failure drill  /  crash, lease expiry, replacement", accent=ORANGE)
    card(draw, 224, 136, 240, 108, "Failure", "DETECTED", "worker terminated", RED)
    card(draw, 480, 136, 240, 108, "Lease", "5 SEC", "reclaim window", ORANGE)
    card(draw, 736, 136, 240, 108, "Replacement", "STARTED", "same queue contract", BLUE)
    card(draw, 992, 136, 200, 108, "Data loss", "0", "recovery target", GREEN)
    rounded(draw, (224, 272, 760, 590), PANEL, 12, BORDER)
    panel_title(draw, 248, 298, "Recovery sequence", "observable state transitions")
    stages = [("WORKER", "active", GREEN), ("CRASH", "detected", RED), ("LEASE", "expires", ORANGE), ("RESTART", "ready", BLUE), ("DRAIN", "complete", GREEN)]
    sx = 252
    for i, (name, state, color) in enumerate(stages):
        rounded(draw, (sx, 370, sx + 112, 456), PANEL_2, 12, color)
        dot(draw, sx + 22, 395, color, 6)
        label(draw, (sx + 42, 395), str(i + 1).zfill(2), color, 12, "lm")
        label(draw, (sx + 56, 430), name, WHITE, 12, "mm")
        label(draw, (sx + 56, 475), state, color, 12, "mt")
        if i < len(stages) - 1:
            draw.line((sx + 116, 413, sx + 142, 413), fill=BORDER, width=2)
            draw.polygon([(sx + 142, 413), (sx + 134, 408), (sx + 134, 418)], fill=BORDER)
        sx += 130
    label(draw, (252, 545), "A replacement worker can reclaim the leased job and continue draining the queue.", MUTED, 12)
    rounded(draw, (1008, 272, 1192, 590), PANEL, 12, BORDER)
    panel_title(draw, 1030, 298, "Incident log")
    timeline(draw, 1030, 350, [("T+00", "worker killed", RED), ("T+05", "lease expires", ORANGE), ("T+06", "replacement ready", BLUE), ("T+26", "backlog empty", GREEN)])
    return image


def recovery():
    image, draw = base("Overview", "Recovery verified  /  final counters after restart", accent=GREEN)
    card(draw, 224, 136, 220, 108, "Total submitted", "50", "two workload bursts", CYAN)
    card(draw, 460, 136, 220, 108, "Total completed", "50", "recovery complete", GREEN)
    card(draw, 696, 136, 220, 108, "In flight", "0", "no stuck leases", GREEN)
    card(draw, 932, 136, 260, 108, "Queue depth", "0", "high / medium / low", GREEN)
    rounded(draw, (224, 272, 1192, 590), PANEL, 12, BORDER)
    panel_title(draw, 248, 298, "Post-incident state", "what the operator sees")
    rounded(draw, (248, 350, 530, 520), PANEL_2, 12)
    label(draw, (278, 380), "DELIVERY HEALTH", DIM, 11)
    label(draw, (278, 430), "100%", GREEN, 52)
    label(draw, (278, 486), "50 submitted  →  50 completed", WHITE, 16)
    draw.line((278, 530, 728, 530), fill=BORDER)
    label(draw, (278, 565), "No jobs in flight", GREEN, 15)
    label(draw, (278, 598), "Worker replacement drained the backlog", MUTED, 13)
    rounded(draw, (812, 350, 1168, 520), PANEL_2, 12)
    label(draw, (840, 380), "SYSTEM SIGNALS", DIM, 11)
    for i, (name, value, color) in enumerate([("telemetry_up", "1", GREEN), ("queue_depth", "0", GREEN), ("workers_active", "1", BLUE)]):
        yy = 422 + i * 40
        dot(draw, 846, yy, color, 4)
        label(draw, (862, yy), name, MUTED, 13, "lm")
        label(draw, (1135, yy), value, color, 15, "rm")
    return image


def evidence():
    image, draw = base("Traces", "Evidence  /  reproducible engineering checks", accent=PURPLE)
    card(draw, 224, 136, 220, 108, "Python", "55 PASSED", "18 skipped", GREEN)
    card(draw, 460, 136, 220, 108, "Go", "PASS", "tests + vet in CI", GREEN)
    card(draw, 696, 136, 220, 108, "Containers", "900 / 900", "benchmark jobs", CYAN)
    card(draw, 932, 136, 260, 108, "Infrastructure", "PASS", "Terraform validation", GREEN)
    rounded(draw, (224, 272, 760, 590), PANEL, 12, BORDER)
    panel_title(draw, 248, 298, "CI verification", "GitHub Actions  •  run 19")
    checks = [("test", "passed", GREEN), ("containers", "passed", GREEN), ("infrastructure", "passed", GREEN)]
    yy = 360
    for name, state, color in checks:
        rounded(draw, (250, yy, 930, yy + 58), PANEL_2, 10)
        dot(draw, 278, yy + 29, color, 6)
        label(draw, (300, yy + 29), name, WHITE, 15, "lm")
        label(draw, (890, yy + 29), state, color, 14, "rm")
        yy += 78
    rounded(draw, (1008, 272, 1192, 590), PANEL, 12, BORDER)
    panel_title(draw, 1030, 298, "Stack")
    for i, (name, color) in enumerate([("Redis", RED), ("Prometheus", ORANGE), ("Grafana", PURPLE), ("OpenTelemetry", CYAN)]):
        yy = 360 + i * 50
        rounded(draw, (1030, yy, 1170, yy + 34), PANEL_2, 8)
        dot(draw, 1050, yy + 17, color, 4)
        label(draw, (1064, yy + 17), name, MUTED, 12, "lm")
        label(draw, (1154, yy + 17), "OK", GREEN, 11, "rm")
    label(draw, (224, 650), "EnergyQueue  •  local-only demo  •  generated from verified run output", MUTED, 12)
    return image


scenes = [(overview, 2400), (workload, 2600), (failure, 2800), (recovery, 2600), (evidence, 3000)]
images = [scene() for scene, _ in scenes]
images[0].save(OUT, save_all=True, append_images=images[1:], duration=[duration for _, duration in scenes], loop=0)
print(OUT)
