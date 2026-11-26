#!/usr/bin/env python3
"""把九宫格表情包切成 9 张，并合成一个会动的微信 GIF 表情包。"""
import os
from PIL import Image

SRC = "/Users/thomas/.dsh/attachments/v1/objects/0d/0d84e3a8644117e619ad9a231704cbbbbf3c26eae6371d7d8e02658fa4a0e2cc"
OUT = os.path.dirname(os.path.abspath(__file__))

# 九宫格边界（由内容分布自动测得）
COLS = [(90, 480), (590, 950), (1050, 1470)]
ROWS = [(40, 492), (492, 988), (988, 1510)]

SIZE = 240          # 微信表情包标准尺寸
PAD = 12            # 画布留白
MARGIN = 6          # 裁切时保留的白色边距
NCOLORS = 64        # 调色板颜色数，控制体积（微信上限 500KB）
# 每张表情：弹入 2 帧 + 停留 1 帧
ANIM = ((0.80, 80), (1.0, 110), (1.0, 300))


def content_bbox(cell):
    """返回格子内非白内容的包围盒。"""
    px = cell.load()
    w, h = cell.size
    x0, y0, x1, y1 = w, h, -1, -1
    for y in range(h):
        for x in range(w):
            r, g, b = px[x, y]
            if max(r, g, b) - min(r, g, b) > 12 or max(r, g, b) < 235:
                if x < x0: x0 = x
                if x > x1: x1 = x
                if y < y0: y0 = y
                if y > y1: y1 = y
    if x1 < 0:
        return (0, 0, w, h)
    return (max(0, x0 - MARGIN), max(0, y0 - MARGIN),
            min(w, x1 + MARGIN + 1), min(h, y1 + MARGIN + 1))


def crop_cells():
    src = Image.open(SRC).convert("RGB")
    cells = []
    for r, (y0, y1) in enumerate(ROWS):
        for c, (x0, x1) in enumerate(COLS):
            cell = src.crop((x0, y0, x1, y1))
            cell = cell.crop(content_bbox(cell))
            idx = r * 3 + c + 1
            cell.save(os.path.join(OUT, f"sticker_{idx}.png"))
            cells.append(cell)
    return cells


def fit(cell, scale):
    """把格子按 scale 缩放并居中贴到 240x240 白底画布。"""
    box = SIZE - PAD * 2
    w, h = cell.size
    k = box / max(w, h) * scale
    nw, nh = max(1, round(w * k)), max(1, round(h * k))
    im = cell.resize((nw, nh), Image.LANCZOS)
    canvas = Image.new("RGB", (SIZE, SIZE), (255, 255, 255))
    canvas.paste(im, ((SIZE - nw) // 2, (SIZE - nh) // 2))
    return canvas


def build_gif(cells):
    frames, durations = [], []
    for cell in cells:
        for sc, d in ANIM:
            frames.append(fit(cell, sc).convert("P", palette=Image.ADAPTIVE, colors=NCOLORS))
            durations.append(d)

    out = os.path.join(OUT, "wechat_sticker.gif")
    frames[0].save(
        out, save_all=True, append_images=frames[1:], duration=durations,
        loop=0, optimize=True, disposal=2,
    )
    return out


def build_preview(cells):
    """静态预览：九宫格排布，便于确认切分是否正确。"""
    sheet = Image.new("RGB", (SIZE * 3, SIZE * 3), (235, 235, 235))
    for i, cell in enumerate(cells):
        sheet.paste(fit(cell, 1.0), ((i % 3) * SIZE, (i // 3) * SIZE))
    p = os.path.join(OUT, "preview_grid.png")
    sheet.save(p)
    return p


if __name__ == "__main__":
    cells = crop_cells()
    print("cells:", len(cells), [c.size for c in cells])
    g = build_gif(cells)
    p = build_preview(cells)
    print("gif:", g, os.path.getsize(g), "bytes")
    print("preview:", p)