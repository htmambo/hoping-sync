#!/usr/bin/env python3
"""生成「多端同步」的应用图标与各平台资源。

设计要点
- 底板为连续曲率的 squircle（超椭圆），四个角同样圆润；
- 双向循环箭头使用恒定半径的真圆弧，上下对称、不会像二次贝塞尔那样被压扁；
- 两段箭头各用一种颜色，便于一眼分辨同步方向；
- 云朵放大后作为箭头的衬底，箭头叠在云朵之上；
- macOS 菜单栏另出一份纯黑单色模板图，系统按深浅色自动反色。

用法：python3 scripts/make_icons.py
"""
from __future__ import annotations

import math
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ICONS = ROOT / "icons"

SIZE = 128.0
CX = CY = SIZE / 2

BG_TOP = "#199a8c"
BG_BOTTOM = "#0f7d72"
CLOUD = "#ffffff"      # 云朵：白色，作为箭头的衬底
ARROW_TOP = "#0f6f66"    # 上弧箭头：深青
ARROW_BOTTOM = "#2fa88f"  # 下弧箭头：中青
WHITE = "#ffffff"
BLACK = "#000000"

# 圆环：两段 140° 的真圆弧首尾相接，各自箭头位于弧线终点
ARC_SPAN = 140.0

# 云朵：宽扁的椭圆打底 + 几个互相重叠的圆做起伏；轮廓全是圆弧，没有直线边
CLOUD_ELLIPSE = (64.0, 66.0, 50.0, 33.0)
CLOUD_CIRCLES = (
    (38.0, 51.0, 21.0),   # 左包
    (64.0, 41.0, 24.0),   # 顶部大包
    (90.0, 52.0, 20.0),   # 右包
)

# 应用图标：箭头叠在云朵上
APP_RING_R = 26.0
APP_RING_W = 9.0
# 菜单栏图标：只保留箭头，22pt 下才够清晰
TRAY_RING_R = 44.0
TRAY_RING_W = 13.0


def polar(angle_deg: float, radius: float) -> tuple[float, float]:
    """按极角取圆环上的点（y 轴向下，与 SVG 一致）。"""
    a = math.radians(angle_deg)
    return CX + radius * math.cos(a), CY + radius * math.sin(a)


def arc_path(start: float, end: float, radius: float) -> str:
    """顺时针圆弧：角度递增，SVG sweep-flag=1。"""
    x1, y1 = polar(start, radius)
    x2, y2 = polar(end, radius)
    large = 1 if (end - start) % 360 > 180 else 0
    return f"M {x1:.2f} {y1:.2f} A {radius:.2f} {radius:.2f} 0 {large} 1 {x2:.2f} {y2:.2f}"


def head_points(angle: float, radius: float, stroke: float) -> str:
    """箭头头部三角形。

    顶点必须越过圆弧终点，否则弧线笔画的方形端头比三角形尖端还宽，
    会在尖端两侧露出缺口（渲染成燕尾状）。因此以弧线终点为底边中点，
    顶点沿行进方向前伸，完整罩住笔画末端。
    """
    rad = math.radians(angle)
    ax, ay = polar(angle, radius)
    ux, uy = -math.sin(rad), math.cos(rad)   # 顺时针行进方向
    nx, ny = math.cos(rad), math.sin(rad)   # 径向
    tx, ty = ax + ux * (stroke * 1.2), ay + uy * (stroke * 1.2)     # 顶点：越过终点
    half = stroke * 0.92
    # 底边略微回退到弧线内部，让三角形压住笔画的方形端头，
    # 否则接缝处会留下一条细线。
    bx, by = ax - ux * (stroke * 0.12), ay - uy * (stroke * 0.12)
    return (
        f"M {tx:.2f} {ty:.2f} "
        f"L {bx + nx * half:.2f} {by + ny * half:.2f} "
        f"L {bx - nx * half:.2f} {by - ny * half:.2f} Z"
    )


def squircle_path(n: float = 5.0, samples: int = 48) -> str:
    """超椭圆（|x/a|^n + |y/a|^n = 1）采样后用 Catmull-Rom 转三次贝塞尔，得到连续曲率圆角。"""
    a = SIZE / 2
    pts = []
    for i in range(samples):
        t = 2 * math.pi * i / samples
        c, s = math.cos(t), math.sin(t)
        pts.append((CX + a * math.copysign(abs(c) ** (2 / n), c),
                    CY + a * math.copysign(abs(s) ** (2 / n), s)))

    def f(p: tuple[float, float]) -> str:
        return f"{p[0]:.2f} {p[1]:.2f}"

    d = [f"M {f(pts[0])}"]
    for i in range(samples):
        p0, p1 = pts[(i - 1) % samples], pts[i]
        p2, p3 = pts[(i + 1) % samples], pts[(i + 2) % samples]
        c1 = (p1[0] + (p2[0] - p0[0]) / 6.0, p1[1] + (p2[1] - p0[1]) / 6.0)
        c2 = (p2[0] - (p3[0] - p1[0]) / 6.0, p2[1] - (p3[1] - p1[1]) / 6.0)
        d.append(f"C {f(c1)} {f(c2)} {f(p2)}")
    d.append("Z")
    return " ".join(d)


def cloud_markup(fill: str) -> str:
    """云朵：宽扁的椭圆打底 + 三个互相重叠的圆做起伏。

    轮廓全部是圆弧：椭圆负责整条平滑的下缘，各圆之间充分重叠，
    因此不会出现平直的底边或尖角，看上去是蓬松的云而不是硬块。
    """
    ex, ey, rx, ry = CLOUD_ELLIPSE
    parts = [f'<ellipse cx="{ex:.2f}" cy="{ey:.2f}" rx="{rx:.2f}" ry="{ry:.2f}"/>']
    parts += [f'<circle cx="{cx:.2f}" cy="{cy:.2f}" r="{rad:.2f}"/>' for cx, cy, rad in CLOUD_CIRCLES]
    return f'<g fill="{fill}">{"".join(parts)}</g>'


def ring_markup(color_top: str, color_bottom: str, radius: float, stroke: float) -> str:
    """两段圆弧首尾相接地追尾：上弧与下弧各用一种颜色，箭头位于弧线终点。"""
    a1_start, a1_end = 200.0, 200.0 + ARC_SPAN   # 左上交顶部，箭头在右上
    a2_start, a2_end = 20.0, 20.0 + ARC_SPAN     # 右下跌底部，箭头在左下
    return (
        f'<g fill="none" stroke-width="{stroke}" stroke-linecap="butt">'
        f'<path stroke="{color_top}" d="{arc_path(a1_start, a1_end, radius)}"/>'
        f'<path stroke="{color_bottom}" d="{arc_path(a2_start, a2_end, radius)}"/>'
        f'</g>'
        f'<path fill="{color_top}" d="{head_points(a1_end, radius, stroke)}"/>'
        f'<path fill="{color_bottom}" d="{head_points(a2_end, radius, stroke)}"/>'
    )


def app_svg() -> str:
    """应用图标：squircle 底板 + 云朵衬底 + 双色循环箭头。"""
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{SIZE:.0f}" height="{SIZE:.0f}" viewBox="0 0 {SIZE:.0f} {SIZE:.0f}">\n'
        f'  <defs>\n'
        f'    <linearGradient id="bg" x1="0" y1="0" x2="0" y2="1">\n'
        f'      <stop offset="0" stop-color="{BG_TOP}"/>\n'
        f'      <stop offset="1" stop-color="{BG_BOTTOM}"/>\n'
        f'    </linearGradient>\n'
        f'  </defs>\n'
        f'  <path d="{squircle_path()}" fill="url(#bg)"/>\n'
        f'  {cloud_markup(CLOUD)}\n'
        f'  {ring_markup(ARROW_TOP, ARROW_BOTTOM, APP_RING_R, APP_RING_W)}\n'
        f'</svg>\n'
    )


def tray_svg() -> str:
    """macOS 菜单栏模板图：纯黑单色、透明背景，只有双向箭头。

    菜单栏只有 22pt 高，塞进云朵会糊成一团，所以这里只保留最易辨认的箭头环。
    """
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{SIZE:.0f}" height="{SIZE:.0f}" viewBox="0 0 {SIZE:.0f} {SIZE:.0f}">\n'
        f'  {ring_markup(BLACK, BLACK, TRAY_RING_R, TRAY_RING_W)}\n'
        f'</svg>\n'
    )


def tauri_cli() -> list[str]:
    if cli := shutil.which("tauri"):
        return [cli]
    if shutil.which("npx"):
        return ["npx", "--yes", "@tauri-apps/cli@2.13.1"]
    raise SystemExit("需要 tauri CLI 或 npx")


def render(svg: Path, out: Path, png_sizes: list[int] | None = None) -> None:
    cmd = [*tauri_cli(), "icon", str(svg), "-o", str(out)]
    if png_sizes:
        cmd += ["--png", ",".join(str(s) for s in png_sizes)]
    subprocess.run(cmd, cwd=ROOT, check=True, stdout=subprocess.DEVNULL)


def main() -> None:
    ICONS.mkdir(exist_ok=True)
    app_svg_path = ICONS / "app-icon.svg"
    app_svg_path.write_text(app_svg(), encoding="utf-8")
    tray_svg_path = ICONS / "tray.svg"
    tray_svg_path.write_text(tray_svg(), encoding="utf-8")

    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "app"
        render(app_svg_path, out)
        # 应用图标：Windows 用 .ico，macOS 用 .icns，Linux/通用用 PNG。
        for name in ("32x32.png", "128x128.png", "128x128@2x.png", "icon.icns", "icon.ico"):
            shutil.copy2(out / name, ICONS / name)
        # build.rs 的 Windows 窗口图标沿用 128×128 的 PNG，保持既有逻辑不变。
        shutil.copy2(out / "128x128.png", ICONS / "icon.png")

        # 菜单栏模板图只需要一张 44×44 的 PNG（macOS 菜单栏 22pt @2x）。
        tray_out = Path(tmp) / "tray"
        render(tray_svg_path, tray_out, png_sizes=[44])
        shutil.copy2(tray_out / "44x44.png", ICONS / "tray.png")

    # 界面标题栏用的标志与应用图标保持一致，避免两处图形不同步。
    (ROOT / "ui" / "logo.svg").write_text(app_svg(), encoding="utf-8")
    print("图标已生成：", ICONS)


if __name__ == "__main__":
    main()
