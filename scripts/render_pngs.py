"""
将 charts/*.svg 高清渲染为 docs/images/*.png（2x 视网膜分辨率），
解决部分 Markdown 预览器不支持 ../ 跨级路径或拦截外部 SVG 的问题。
"""

from __future__ import annotations

import re
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHARTS_DIR = ROOT / "charts"
OUT_DIR = ROOT / "docs" / "images"
OUT_DIR.mkdir(parents=True, exist_ok=True)

EDGE_CANDIDATES = [
    Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"),
    Path(r"C:\Program Files\Microsoft\Edge\Application\msedge.exe"),
    Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe"),
]


def find_browser() -> Path:
    for p in EDGE_CANDIDATES:
        if p.exists():
            return p
    raise FileNotFoundError("未找到 Edge 或 Chrome，无法将 SVG 渲染为 PNG")


def parse_svg_size(svg_text: str) -> tuple[int, int]:
    wm = re.search(r'width="(\d+)"', svg_text)
    hm = re.search(r'height="(\d+)"', svg_text)
    return (int(wm.group(1)) if wm else 1040, int(hm.group(1)) if hm else 580)


def main() -> None:
    browser = find_browser()
    svgs = sorted(CHARTS_DIR.glob("*.svg"))
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        for svg_path in svgs:
            svg_text = svg_path.read_text(encoding="utf-8")
            w, h = parse_svg_size(svg_text)
            html_path = tmp / f"{svg_path.stem}.html"
            html_path.write_text(
                f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><style>
html, body {{ margin: 0; padding: 0; width: {w}px; height: {h}px; overflow: hidden; background: #fff; }}
svg {{ display: block; width: {w}px; height: {h}px; }}
</style></head><body>{svg_text}</body></html>""",
                encoding="utf-8",
            )
            out_png = OUT_DIR / f"{svg_path.stem}.png"
            cmd = [
                str(browser),
                "--headless=new",
                "--disable-gpu",
                "--hide-scrollbars",
                "--force-device-scale-factor=2",
                f"--window-size={w},{h}",
                f"--screenshot={out_png}",
                html_path.as_uri(),
            ]
            subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            print(f"Rendered {out_png.name} ({w}x{h} @2x, {out_png.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
