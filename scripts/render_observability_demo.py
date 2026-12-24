"""Render a short, self-contained portfolio demo from verified measurements."""

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "energyqueue-observability-demo.gif"
W, H = 1280, 720
BG = (15, 23, 42)
WHITE = (226, 232, 240)
MUTED = (148, 163, 184)
GREEN = (74, 222, 128)
BLUE = (96, 165, 250)
ORANGE = (251, 146, 60)


def font(size):
    for path in ("/System/Library/Fonts/SFNS.ttf", "/System/Library/Fonts/Helvetica.ttc"):
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def frame(title, subtitle, rows, accent=BLUE):
    image = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 0, 14, H), fill=accent)
    draw.text((70, 58), title, fill=WHITE, font=font(42))
    draw.text((72, 120), subtitle, fill=MUTED, font=font(22))
    y = 215
    for label, value, color in rows:
        draw.rounded_rectangle((72, y, 1208, y + 68), radius=12, fill=(30, 41, 59))
        draw.text((100, y + 18), label, fill=MUTED, font=font(22))
        draw.text((680, y + 16), value, fill=color, font=font(26))
        y += 92
    draw.text((72, 650), "EnergyQueue  •  local-only demo  •  simulated inference jobs", fill=MUTED, font=font(18))
    return image


frames = [
    (frame("EnergyQueue observability", "Prometheus • Grafana • OpenTelemetry", [("Local stack", "ready", GREEN), ("Redis telemetry", "connected", GREEN), ("Trace receiver", "OTLP :4317", BLUE)]), 1800),
    (frame("Variable workload", "30 mixed-priority inference jobs", [("Queue depth", "high 0  medium 0  low 0", GREEN), ("Workers active", "python 0  go 0", BLUE), ("Completed", "30 / 30", GREEN), ("Telemetry health", "1.0", GREEN)]), 2600),
    (frame("Worker failure drill", "The active worker is killed during a burst", [("Crash", "worker terminated", ORANGE), ("Lease policy", "5 seconds", ORANGE), ("Replacement", "worker restarted", BLUE), ("Recovery", "backlog reprocessed", ORANGE)]), 2600),
    (frame("Recovery verified", "A replacement worker drains the backlog", [("Jobs submitted", "50 total", BLUE), ("Jobs completed", "50 total", GREEN), ("Jobs in flight", "0", GREEN), ("Queue depth", "0", GREEN)]), 2600),
    (frame("Measured result", "GitHub Actions verifies the same repository", [("Python tests", "55 passed", GREEN), ("Go tests and vet", "passed", GREEN), ("Docker benchmark", "900 / 900 jobs", GREEN), ("Terraform validation", "passed", GREEN)]), 2600),
]

images = []
for image, duration in frames:
    images.append(image)
    image.info["duration"] = duration
images[0].save(OUT, save_all=True, append_images=images[1:], duration=[x[1] for x in frames], loop=0)
print(OUT)
