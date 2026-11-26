"""
GPU Rent Scout - 多源全网版（含广东省政府/招投标平台直接抓取 + 微信展示）
获取路线：
  1. 全网搜索：DuckDuckGo / Bing / 百度 并发抓取 5090 / Pro6000 / 4090 等出租求租信息
  2. 政府/招投标平台：直接抓取 ccgp.gov.cn 及广东省各平台公开招标/政府采购公告
  3. 行业 RSS：支持自定义招标网/行业媒体 RSS 订阅
  4. 代理支持：读取系统代理环境变量，或在代码中直接配置 HTTP/SOCKS 代理
  5. 提取电话、微信、QQ、邮箱；自动评分、入库、去重
  6. 网页看板：卡片式展示，搜索筛选，客户状态管理，一键话术复制，导出 CSV
  7. 定时自动抓取 + 钉钉/企业微信推送
  8. 微信展示：配置个人微信号，页面生成二维码供客户扫码添加；外展话术自动带上微信
"""

import re
import hashlib
import sqlite3
import threading
import time
import csv
import io
import concurrent.futures
import os
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from urllib.parse import quote, urljoin, urlparse
from abc import ABC, abstractmethod

import requests
from bs4 import BeautifulSoup
from fastapi import FastAPI, Query, Path, Body, UploadFile, File
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

# ====================== 配置 ======================
DB_PATH = "gpu_rent_leads_enhanced.db"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

# ---------- 代理配置（优先读取系统环境变量，可在此处手动覆盖）----------
PROXY = os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY") or ""
# 手动设置示例：PROXY = "http://127.0.0.1:7890" 或 "socks5://127.0.0.1:1080"
PROXIES = {"http": PROXY, "https": PROXY} if PROXY else None

# ---------- 搜索关键词（算力租赁 + 招投标意图）----------
KEYWORDS = [
    # 中文 - 出租/求租
    "5090 服务器出租", "RTX 5090 租赁", "Pro6000 服务器出租",
    "4090 服务器出租", "GPU 服务器出租", "AI 服务器租赁",
    "算力服务器出租", "5090 云服务器", "显卡服务器出租",
    "5090 求租", "4090 求租", "GPU 集群租赁", "算力云",
    # 中文 - 招投标/政府采购
    "算力 公开招标", "智算中心 招标", "GPU 集群 采购",
    "人工智能计算资源 采购", "AI 基础设施 招标",
    "数据中心 服务器 采购", "云计算 资源 求租",
    "算力租赁 采购", "智算 集群 采购", "算力中心 建设 招标",
    "算力租赁 竞争性谈判", "GPU 服务器 单一来源 采购",
    # 英文
    "GPU server rental", "AI cluster procurement",
    "compute power tender", "H100 cluster bidding",
    "AI infrastructure procurement", "GPU cloud rental"
]

# ---------- 政府/招投标平台域名（site: 定向搜索用）----------
TARGET_DOMAINS = [
    "ccgp.gov.cn",
    "bidcenter.com.cn",
    "cebpubservice.com",
    "gov.cn",
    "gdzfc.gov.cn",           # 广东省政府采购网
    "gdgpo.czt.gd.gov.cn",    # 广东省公共资源交易平台
    "gztpg.gov.cn",           # 广州市公共资源交易平台
    "szggzyjy.gov.cn",        # 深圳市公共资源交易平台
]

# ---------- 广东省平台直接抓取配置----------
GUANGDONG_SITES = [
    {
        "name": "广东省政府采购网",
        "list_url": "https://www.gdzfc.gov.cn/cms/news/gdzfcw/view.do?keywords={kw}",
        "item_selector": ".news-list li, .list li, .result-list li, tr",
        "title_selector": "a, .title, .list-title",
        "link_selector": "a",
        "date_selector": ".date, .publish-date, .time, td:nth-last-child(1)",
        "base_url": "https://www.gdzfc.gov.cn",
    },
    {
        "name": "广东省公共资源交易平台",
        "list_url": "https://gdgpo.czt.gd.gov.cn/front/search/category.html?keywords={kw}",
        "item_selector": ".list-item, .search-result li, .result-item, tr",
        "title_selector": "a, .title",
        "link_selector": "a",
        "date_selector": ".date, .publish-date, .time",
        "base_url": "https://gdgpo.czt.gd.gov.cn",
    },
    {
        "name": "广州市公共资源交易平台",
        "list_url": "https://www.gztpg.gov.cn/front/search/category.html?keywords={kw}",
        "item_selector": ".list-item, .search-result li, .result-item, tr",
        "title_selector": "a, .title",
        "link_selector": "a",
        "date_selector": ".date, .publish-date, .time",
        "base_url": "https://www.gztpg.gov.cn",
    },
    {
        "name": "深圳市公共资源交易平台",
        "list_url": "https://www.szggzyjy.gov.cn/front/search/category.html?keywords={kw}",
        "item_selector": ".list-item, .search-result li, .result-item, tr",
        "title_selector": "a, .title",
        "link_selector": "a",
        "date_selector": ".date, .publish-date, .time",
        "base_url": "https://www.szggzyjy.gov.cn",
    },
]

# 广东省抓取关键词
GUANGDONG_KEYWORDS = [
    "算力", "智算中心", "GPU", "服务器", "AI 计算", "数据中心",
    "算力租赁", "算力采购", "高性能计算", "人工智能计算资源"
]

# ---------- 行业 RSS（可自行增删）----------
RSS_FEEDS = [
    # 示例：请替换为你行业内真实的 RSS 源
    # "https://www.36kr.com/feed",
]

# 抓取间隔（秒）
SCRAPE_INTERVAL_SECONDS = 6 * 60 * 60

# 钉钉 / 企业微信 Webhook URL
WEBHOOK_URL = ""

# 搜索引擎模板
SEARCH_ENGINES = {
    "duckduckgo": "https://html.duckduckgo.com/html/?q={query}",
    "bing": "https://www.bing.com/search?q={query}",
    "baidu": "https://www.baidu.com/s?wd={query}",
}

LEAD_STATUSES = ["new", "contacted", "qualified", "deal", "lost"]
STATUS_LABELS = {
    "new": "新增", "contacted": "已联系", "qualified": "有意向",
    "deal": "已成交", "lost": "废弃",
}
STATUS_COLORS = {
    "new": "#2563eb", "contacted": "#0ea5e9", "qualified": "#10b981",
    "deal": "#8b5cf6", "lost": "#9ca3af",
}

# ====================== 数据库 ======================
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS leads (
            id TEXT PRIMARY KEY,
            title TEXT,
            url TEXT,
            source TEXT,
            snippet TEXT,
            phone TEXT,
            wechat TEXT,
            qq TEXT,
            email TEXT,
            score REAL,
            status TEXT DEFAULT 'new',
            created_at TEXT,
            contacted_at TEXT,
            notes TEXT,
            outreach_text TEXT
        )
    """)
    for col_def in [
        "ALTER TABLE leads ADD COLUMN status TEXT DEFAULT 'new'",
        "ALTER TABLE leads ADD COLUMN contacted_at TEXT",
        "ALTER TABLE leads ADD COLUMN notes TEXT",
        "ALTER TABLE leads ADD COLUMN outreach_text TEXT",
    ]:
        try:
            c.execute(col_def)
        except sqlite3.OperationalError:
            pass

    # 算力云商目录表（与商机线索分开管理，独立模块）
    c.execute("""
        CREATE TABLE IF NOT EXISTS cloud_vendors (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            company TEXT,
            website TEXT,
            region TEXT,              -- 地区（如 广东、北京、上海、海外）
            vendor_type TEXT,         -- 云商类型：算力云、IDC机房、二手设备商、综合服务商
            gpu_models TEXT,          -- 支持的GPU型号（如 H100, A100, 5090, 4090）
            price_range TEXT,         -- 价格范围备注
            contact_phone TEXT,
            contact_wechat TEXT,
            contact_email TEXT,
            description TEXT,
            status TEXT DEFAULT 'active',           -- active / inactive
            follow_status TEXT DEFAULT 'untouched', -- 未联系 / 已联系 / 洽谈中 / 已合作 / 已失效
            cooperation_level TEXT DEFAULT 'C',     -- 合作等级：A / B / C
            from_lead_id TEXT,                      -- 源自哪条商机线索id
            created_at TEXT,
            updated_at TEXT
        )
    """)
    # 为旧数据库迁移新列
    vendor_cols = [r[1] for r in c.execute("PRAGMA table_info(cloud_vendors)")]
    vendor_migrations = [
        ("vendor_type", "TEXT"),
        ("follow_status", "TEXT DEFAULT 'untouched'"),
        ("cooperation_level", "TEXT DEFAULT 'C'"),
        ("from_lead_id", "TEXT"),
    ]
    for col_name, col_def in vendor_migrations:
        if col_name not in vendor_cols:
            try:
                c.execute(f"ALTER TABLE cloud_vendors ADD COLUMN {col_name} {col_def}")
            except sqlite3.OperationalError:
                pass
    conn.commit()
    conn.close()

def lead_exists(lead_id: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT 1 FROM leads WHERE id=?", (lead_id,))
    r = c.fetchone()
    conn.close()
    return r is not None

def save_lead(lead: Dict):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT OR REPLACE INTO leads
        (id,title,url,source,snippet,phone,wechat,qq,email,score,status,created_at,contacted_at,notes,outreach_text)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (
        lead["id"], lead["title"], lead["url"], lead["source"], lead.get("snippet",""),
        lead.get("phone",""), lead.get("wechat",""), lead.get("qq",""), lead.get("email",""),
        lead["score"], lead.get("status","new"), lead["created_at"],
        lead.get("contacted_at",""), lead.get("notes",""), lead.get("outreach_text","")
    ))
    conn.commit()
    conn.close()

def get_leads(
    days: int = 7,
    min_score: float = 0.0,
    status: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 1000,
) -> List[Dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    since = (datetime.now() - timedelta(days=days)).isoformat()
    sql = """
        SELECT id,title,url,source,snippet,phone,wechat,qq,email,score,status,created_at,contacted_at,notes,outreach_text
        FROM leads
        WHERE created_at >= ? AND score >= ?
    """
    params: List = [since, min_score]
    if status and status in LEAD_STATUSES:
        sql += " AND status = ?"
        params.append(status)
    if search:
        sql += " AND (title LIKE ? OR snippet LIKE ? OR phone LIKE ? OR wechat LIKE ?)"
        like = f"%{search}%"
        params.extend([like, like, like, like])
    sql += " ORDER BY score DESC, created_at DESC LIMIT ?"
    params.append(limit)
    c.execute(sql, params)
    rows = c.fetchall()
    conn.close()
    cols = [
        "id","title","url","source","snippet","phone","wechat","qq","email",
        "score","status","created_at","contacted_at","notes","outreach_text"
    ]
    return [dict(zip(cols, r)) for r in rows]

def get_stats() -> Dict:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    since = (datetime.now() - timedelta(days=7)).isoformat()
    c.execute("SELECT COUNT(*) FROM leads WHERE created_at >= ?", (since,))
    total = c.fetchone()[0]
    c.execute("SELECT status, COUNT(*) FROM leads WHERE created_at >= ? GROUP BY status", (since,))
    by_status = {r[0]: r[1] for r in c.fetchall()}
    conn.close()
    return {"total_7d": total, "by_status": by_status}

def update_lead_status(lead_id: str, status: str, notes: Optional[str] = None) -> bool:
    if status not in LEAD_STATUSES:
        return False
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id FROM leads WHERE id=?", (lead_id,))
    if not c.fetchone():
        conn.close()
        return False
    now = datetime.now().isoformat()
    if status in ("contacted", "qualified", "deal", "lost"):
        c.execute(
            "UPDATE leads SET status=?, contacted_at=?, notes=COALESCE(?, notes) WHERE id=?",
            (status, now, notes, lead_id),
        )
    else:
        c.execute("UPDATE leads SET status=?, notes=COALESCE(?, notes) WHERE id=?", (status, notes, lead_id))
    conn.commit()
    conn.close()
    return True

# ====================== 算力云商独立模块 ======================
VENDOR_TYPES = ["算力云", "IDC机房", "二手设备商", "综合服务商", "其他"]
FOLLOW_STATUSES = ["untouched", "contacted", "negotiating", "partnered", "invalid"]
FOLLOW_LABELS = {
    "untouched": "未联系", "contacted": "已联系", "negotiating": "洽谈中",
    "partnered": "已合作", "invalid": "已失效",
}
COOPERATION_LEVELS = ["A", "B", "C"]

def vendor_exists(vendor_id: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT 1 FROM cloud_vendors WHERE id=?", (vendor_id,))
    r = c.fetchone()
    conn.close()
    return r is not None

def save_vendor(vendor: Dict):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT OR REPLACE INTO cloud_vendors
        (id,name,company,website,region,vendor_type,gpu_models,price_range,contact_phone,
         contact_wechat,contact_email,description,status,follow_status,cooperation_level,
         from_lead_id,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (
        vendor["id"], vendor["name"], vendor.get("company",""), vendor.get("website",""),
        vendor.get("region",""), vendor.get("vendor_type",""), vendor.get("gpu_models",""),
        vendor.get("price_range",""), vendor.get("contact_phone",""), vendor.get("contact_wechat",""),
        vendor.get("contact_email",""), vendor.get("description",""), vendor.get("status","active"),
        vendor.get("follow_status","untouched"), vendor.get("cooperation_level","C"),
        vendor.get("from_lead_id",""), vendor.get("created_at",""), vendor.get("updated_at","")
    ))
    conn.commit()
    conn.close()

def get_vendors(
    region: Optional[str] = None,
    status: str = "active",
    vendor_type: Optional[str] = None,
    follow_status: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 500,
) -> List[Dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    sql = """
        SELECT id,name,company,website,region,vendor_type,gpu_models,price_range,contact_phone,
               contact_wechat,contact_email,description,status,follow_status,cooperation_level,
               from_lead_id,created_at,updated_at
        FROM cloud_vendors
        WHERE status = ?
    """
    params: List = [status]
    if region:
        sql += " AND region = ?"
        params.append(region)
    if vendor_type:
        sql += " AND vendor_type = ?"
        params.append(vendor_type)
    if follow_status:
        sql += " AND follow_status = ?"
        params.append(follow_status)
    if search:
        sql += " AND (name LIKE ? OR company LIKE ? OR gpu_models LIKE ? OR description LIKE ?)"
        like = f"%{search}%"
        params.extend([like, like, like, like])
    sql += " ORDER BY name ASC LIMIT ?"
    params.append(limit)
    c.execute(sql, params)
    rows = c.fetchall()
    conn.close()
    cols = ["id","name","company","website","region","vendor_type","gpu_models","price_range",
            "contact_phone","contact_wechat","contact_email","description","status",
            "follow_status","cooperation_level","from_lead_id","created_at","updated_at"]
    return [dict(zip(cols, r)) for r in rows]

def get_vendor_regions() -> List[str]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT DISTINCT region FROM cloud_vendors WHERE region IS NOT NULL AND region != '' ORDER BY region")
    rows = c.fetchall()
    conn.close()
    return [r[0] for r in rows]

def update_vendor(vendor_id: str, updates: Dict) -> bool:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id FROM cloud_vendors WHERE id=?", (vendor_id,))
    if not c.fetchone():
        conn.close()
        return False
    fields = []
    params = []
    allowed = ("name","company","website","region","vendor_type","gpu_models","price_range",
               "contact_phone","contact_wechat","contact_email","description","status",
               "follow_status","cooperation_level","from_lead_id")
    for k, v in updates.items():
        if k in allowed:
            fields.append(f"{k}=?")
            params.append(v)
    if not fields:
        conn.close()
        return False
    fields.append("updated_at=?")
    params.append(datetime.now().isoformat())
    params.append(vendor_id)
    c.execute(f"UPDATE cloud_vendors SET {', '.join(fields)} WHERE id=?", params)
    conn.commit()
    conn.close()
    return True

def delete_vendor(vendor_id: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM cloud_vendors WHERE id=?", (vendor_id,))
    conn.commit()
    deleted = c.rowcount > 0
    conn.close()
    return deleted

def import_vendors_csv(csv_text: str) -> Dict:
    """从 CSV 文本批量导入算力云商，返回导入统计"""
    import io as _io
    reader = csv.DictReader(_io.StringIO(csv_text))
    required = {"名称"}
    header = set(reader.fieldnames or [])
    if not required.issubset(header):
        return {"ok": False, "error": f"CSV 必须包含列：{required}"}

    imported = 0
    skipped = 0
    errors = []
    for row_num, row in enumerate(reader, start=2):
        try:
            name = (row.get("名称") or "").strip()
            if not name:
                skipped += 1
                continue
            vid = make_id(name)
            vendor = {
                "id": vid,
                "name": name,
                "company": row.get("公司", "").strip(),
                "website": row.get("网址", "").strip(),
                "region": row.get("地区", "").strip(),
                "vendor_type": row.get("云商类型", "其他").strip(),
                "gpu_models": row.get("GPU型号", "").strip(),
                "price_range": row.get("价格范围", "").strip(),
                "contact_phone": row.get("联系电话", "").strip(),
                "contact_wechat": row.get("微信", "").strip(),
                "contact_email": row.get("邮箱", "").strip(),
                "description": row.get("描述", "").strip(),
                "status": (row.get("状态") or "active").strip(),
                "follow_status": (row.get("跟进状态") or "untouched").strip(),
                "cooperation_level": (row.get("合作等级") or "C").strip(),
                "from_lead_id": row.get("源商机ID", "").strip(),
                "created_at": datetime.now().isoformat(),
                "updated_at": datetime.now().isoformat(),
            }
            if vendor_exists(vid):
                skipped += 1
                continue
            save_vendor(vendor)
            imported += 1
        except Exception as e:
            errors.append(f"第 {row_num} 行：{e}")
    return {"ok": True, "imported": imported, "skipped": skipped, "errors": errors}

def export_vendors_csv(
    region: Optional[str] = None,
    status: str = "active",
    vendor_type: Optional[str] = None,
    follow_status: Optional[str] = None,
    search: Optional[str] = None,
) -> str:
    vendors = get_vendors(region=region, status=status, vendor_type=vendor_type,
                          follow_status=follow_status, search=search, limit=10000)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID","名称","公司","网址","地区","云商类型","GPU型号","价格范围","联系电话","微信","邮箱",
        "描述","状态","跟进状态","合作等级","源商机ID","创建时间","更新时间"
    ])
    for v in vendors:
        writer.writerow([
            v["id"], v["name"], v.get("company",""), v.get("website",""), v.get("region",""),
            v.get("vendor_type",""), v.get("gpu_models",""), v.get("price_range",""),
            v.get("contact_phone",""), v.get("contact_wechat",""), v.get("contact_email",""),
            v.get("description",""), v.get("status",""), v.get("follow_status",""),
            v.get("cooperation_level",""), v.get("from_lead_id",""),
            v.get("created_at",""), v.get("updated_at","")
        ])
    return output.getvalue()

def export_csv(days: int = 7, min_score: float = 0.0, status: Optional[str] = None, search: Optional[str] = None) -> str:
    leads = get_leads(days=days, min_score=min_score, status=status, search=search, limit=10000)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID","标题","来源","URL","摘要","电话","微信","QQ","邮箱","评分","状态",
        "创建时间","联系时间","备注","外展话术"
    ])
    for l in leads:
        writer.writerow([
            l["id"], l["title"], l["source"], l["url"], l.get("snippet",""),
            l.get("phone",""), l.get("wechat",""), l.get("qq",""), l.get("email",""),
            l["score"], l["status"], l["created_at"], l.get("contacted_at",""),
            l.get("notes",""), l.get("outreach_text","")
        ])
    return output.getvalue()

# ====================== 工具函数 ======================
def make_id(url_or_title: str) -> str:
    return hashlib.md5(url_or_title.encode("utf-8")).hexdigest()

def clean_text(t: Optional[str]) -> str:
    if not t:
        return ""
    return re.sub(r"\s+", " ", t).strip()

def extract_contacts(text: str) -> Dict[str, str]:
    result = {"phone": "", "wechat": "", "qq": "", "email": ""}
    if not text:
        return result
    m = re.search(r"(?:(?:\+86|86)[\s-]?)?(1[3-9]\d{9})", text)
    if m:
        result["phone"] = m.group(1)
    m = re.search(r"[\w\.-]+@[\w\.-]+\.\w+", text)
    if m:
        result["email"] = m.group(0)
    m = re.search(r"(?:QQ[:：]?\s*)([1-9]\d{4,11})", text, re.IGNORECASE)
    if m:
        result["qq"] = m.group(1)
    m = re.search(r"(?:微信|WeChat|WX)[:：]?\s*([\u4e00-\u9fa5a-zA-Z0-9_-]{5,30})", text, re.IGNORECASE)
    if m:
        result["wechat"] = m.group(1)
    return result

def score_lead(item: Dict) -> float:
    text = (item.get("title","") + " " + item.get("snippet","")).lower()
    score = 0.0
    kw_hits = sum(1 for k in KEYWORDS if k.lower() in text)
    score += min(kw_hits, 3) * 0.2
    contacts = extract_contacts(item.get("snippet","") + " " + item.get("title",""))
    if contacts["phone"] or contacts["wechat"] or contacts["qq"]:
        score += 0.3
    if any(w in text for w in ["出租", "租赁", "租", "求租", "rent", "rental", "lease"]):
        score += 0.2
    if any(w in text for w in ["招标", "采购", "tender", "procurement", "bidding", "公开招标", "竞争性谈判"]):
        score += 0.2
    score += 0.3
    return round(min(score, 1.0), 2)

def generate_outreach(lead: Dict, my_wechat: str = "", direction: str = "to_lessor") -> str:
    company = clean_text(lead.get("title",""))[:30] or "该客户"
    contact = lead.get("phone") or lead.get("wechat") or lead.get("qq") or "对方"
    wechat_line = f"\n我的微信：{my_wechat}\n（可扫码或搜索添加）" if my_wechat else ""
    if direction == "to_lessor":
        return f"""您好，{company}

我看到您发布的关于 {lead.get('title','')} 的信息，我们有长期稳定的 GPU 服务器用量需求（特别是 5090 / Pro6000 等高端卡）。

请问您目前的机器是否还有空闲？可否提供配置、机房地点、按小时或按月的租金价格，以及测试 IP？

方便的话，可加我微信或电话沟通：{contact}{wechat_line}

期待回复，谢谢。

—— [你的姓名 / 公司名称]"""
    else:
        return f"""您好，{company}

注意到您近期在寻找 {lead.get('title','')} 相关的算力资源。

我们提供弹性 GPU 服务器租赁，支持 5090、4090、Pro6000 等卡型，按小时/按月计费，可快速交付，适合 AI 训练、渲染、推理部署等场景。

贵司当前的算力规模和使用时长大概是多少？可否安排简短沟通？

联系方式：{contact}{wechat_line}

祝工作顺利。

—— [你的姓名 / 公司名称]"""

# ====================== 网络请求工具 ======================
def fetch_html(url: str, timeout: int = 20) -> str:
    try:
        resp = requests.get(
            url,
            headers={"User-Agent": USER_AGENT},
            timeout=timeout,
            proxies=PROXIES,
            verify=False,
        )
        resp.raise_for_status()
        return resp.text
    except Exception as e:
        print(f"[Fetch] 失败 {url}: {e}")
        return ""

# ====================== 连接器（抓取源） ======================
class Connector(ABC):
    name: str = "base"
    @abstractmethod
    def fetch(self) -> List[Dict]:
        pass

class DuckDuckGoConnector(Connector):
    name = "DuckDuckGo"
    def __init__(self, queries: List[str]):
        self.queries = queries
    def fetch(self) -> List[Dict]:
        results = []
        for q in self.queries:
            url = SEARCH_ENGINES["duckduckgo"].format(query=quote(q))
            html = fetch_html(url)
            if not html:
                continue
            soup = BeautifulSoup(html, "html.parser")
            for res in soup.select(".result")[:10]:
                a = res.select_one("a.result__a")
                snippet = res.select_one(".result__snippet")
                if not a:
                    continue
                title = clean_text(a.get_text(" ", strip=True))
                link = a.get("href", "")
                if link.startswith("//"):
                    link = "https:" + link
                snip = clean_text(snippet.get_text(" ", strip=True)) if snippet else ""
                item = {
                    "title": title, "url": link, "snippet": snip, "source": self.name,
                }
                item.update(extract_contacts(snip + " " + title))
                item["score"] = score_lead(item)
                item["id"] = make_id(link or title)
                item["created_at"] = datetime.now().isoformat()
                item["outreach_text"] = generate_outreach(item, "", "to_lessor")
                results.append(item)
        return results

class BingConnector(Connector):
    name = "Bing"
    def __init__(self, queries: List[str]):
        self.queries = queries
    def fetch(self) -> List[Dict]:
        results = []
        for q in self.queries:
            url = SEARCH_ENGINES["bing"].format(query=quote(q))
            html = fetch_html(url)
            if not html:
                continue
            soup = BeautifulSoup(html, "html.parser")
            for li in soup.select("li.b_algo")[:10]:
                a = li.select_one("h2 a")
                snippet = li.select_one(".b_caption p")
                if not a:
                    continue
                title = clean_text(a.get_text(" ", strip=True))
                link = a.get("href", "")
                snip = clean_text(snippet.get_text(" ", strip=True)) if snippet else ""
                item = {
                    "title": title, "url": link, "snippet": snip, "source": self.name,
                }
                item.update(extract_contacts(snip + " " + title))
                item["score"] = score_lead(item)
                item["id"] = make_id(link or title)
                item["created_at"] = datetime.now().isoformat()
                item["outreach_text"] = generate_outreach(item, "", "to_lessor")
                results.append(item)
        return results

class BaiduConnector(Connector):
    name = "Baidu"
    def __init__(self, queries: List[str]):
        self.queries = queries
    def fetch(self) -> List[Dict]:
        results = []
        for q in self.queries:
            url = SEARCH_ENGINES["baidu"].format(query=quote(q))
            html = fetch_html(url)
            if not html:
                continue
            soup = BeautifulSoup(html, "html.parser")
            for res in soup.select(".result")[:10]:
                a = res.select_one("h3 a") or res.select_one("a")
                snippet = res.select_one(".c-abstract") or res.select_one(".c-span-last")
                if not a:
                    continue
                title = clean_text(a.get_text(" ", strip=True))
                link = a.get("href", "")
                snip = clean_text(snippet.get_text(" ", strip=True)) if snippet else ""
                item = {
                    "title": title, "url": link, "snippet": snip, "source": self.name,
                }
                item.update(extract_contacts(snip + " " + title))
                item["score"] = score_lead(item)
                item["id"] = make_id(link or title)
                item["created_at"] = datetime.now().isoformat()
                item["outreach_text"] = generate_outreach(item, "", "to_lessor")
                results.append(item)
        return results

class GovTenderConnector(Connector):
    name = "GovTender"
    def __init__(self, tender_keywords: List[str], domains: List[str]):
        self.tender_keywords = tender_keywords
        self.domains = domains

    def _search_engine_site_queries(self) -> List[str]:
        queries = []
        for domain in self.domains:
            for kw in self.tender_keywords:
                queries.append(f"site:{domain} {kw}")
        return queries

    def _ccgp_direct(self) -> List[Dict]:
        results = []
        headers = {"User-Agent": USER_AGENT}
        for kw in self.tender_keywords[:6]:
            try:
                url = f"https://search.ccgp.gov.cn/bidsearch?searchtype=1&page_index=1&keywords={quote(kw)}"
                html = fetch_html(url, timeout=15)
                if not html:
                    continue
                soup = BeautifulSoup(html, "html.parser")
                for item in soup.select(".vT-srch-result-list-bid, .search-list, tr, .list-item")[:10]:
                    a = item.select_one("a")
                    if not a:
                        continue
                    title = clean_text(a.get_text(" ", strip=True))
                    link = a.get("href", "")
                    if link and not link.startswith("http"):
                        link = urljoin("https://search.ccgp.gov.cn", link)
                    snip = clean_text(item.get_text(" ", strip=True))
                    if not title:
                        continue
                    entry = {
                        "title": title,
                        "url": link,
                        "snippet": snip[:400],
                        "source": "GovTender(ccgp.gov.cn)",
                    }
                    entry.update(extract_contacts(snip + " " + title))
                    entry["score"] = score_lead(entry)
                    entry["id"] = make_id(link or title)
                    entry["created_at"] = datetime.now().isoformat()
                    entry["outreach_text"] = generate_outreach(entry, "", "to_lessor")
                    results.append(entry)
            except Exception as e:
                print(f"[GovTender] ccgp 直接抓取出错 {kw}: {e}")
        return results

    def fetch(self) -> List[Dict]:
        results = []
        site_queries = self._search_engine_site_queries()
        ddg = DuckDuckGoConnector(site_queries)
        bing = BingConnector(site_queries)
        try:
            results.extend(ddg.fetch())
        except Exception as e:
            print(f"[GovTender] DuckDuckGo site: 出错：{e}")
        try:
            results.extend(bing.fetch())
        except Exception as e:
            print(f"[GovTender] Bing site: 出错：{e}")
        try:
            results.extend(self._ccgp_direct())
        except Exception as e:
            print(f"[GovTender] ccgp 直接抓取出错：{e}")
        for r in results:
            r["source"] = f"GovTender({r.get('source','')})"
        return results

class GuangdongDirectConnector(Connector):
    name = "GuangdongDirect"
    def __init__(self, sites: List[Dict], keywords: List[str]):
        self.sites = sites
        self.keywords = keywords

    def fetch(self) -> List[Dict]:
        results = []
        for site in self.sites:
            name = site.get("name", "未知平台")
            base_url = site.get("base_url", "")
            item_sel = site.get("item_selector", "li, tr")
            title_sel = site.get("title_selector", "a, .title")
            link_sel = site.get("link_selector", "a")
            date_sel = site.get("date_selector", "")
            for kw in self.keywords:
                list_url = site.get("list_url", "").format(kw=quote(kw))
                if not list_url:
                    continue
                print(f"[GuangdongDirect] {name} 抓取关键词：{kw}")
                html = fetch_html(list_url, timeout=20)
                if not html:
                    continue
                soup = BeautifulSoup(html, "html.parser")
                items = soup.select(item_sel)
                count = 0
                for item in items[:20]:
                    try:
                        title_el = item.select_one(title_sel)
                        link_el = item.select_one(link_sel)
                        if not title_el and not link_el:
                            continue
                        title = clean_text(title_el.get_text(" ", strip=True)) if title_el else clean_text(link_el.get_text(" ", strip=True))
                        link = link_el.get("href", "") if link_el else ""
                        if link and not link.startswith("http"):
                            link = urljoin(base_url, link)
                        snip_el = item.select_one(date_sel) if date_sel else None
                        snippet = clean_text(snip_el.get_text(" ", strip=True)) if snip_el else clean_text(item.get_text(" ", strip=True))
                        if not title:
                            continue
                        entry = {
                            "title": title,
                            "url": link,
                            "snippet": snippet[:500],
                            "source": f"Guangdong({name})",
                        }
                        entry.update(extract_contacts(snippet + " " + title))
                        entry["score"] = score_lead(entry)
                        entry["id"] = make_id(link or title)
                        entry["created_at"] = datetime.now().isoformat()
                        entry["outreach_text"] = generate_outreach(entry, "", "to_lessor")
                        results.append(entry)
                        count += 1
                    except Exception as e:
                        print(f"[GuangdongDirect] 解析项出错：{e}")
                        continue
                print(f"    {name} 关键词 {kw} 抓取 {count} 条")
        return results

class RSSConnector(Connector):
    name = "RSS"
    def __init__(self, feeds: List[str]):
        self.feeds = feeds
    def fetch(self) -> List[Dict]:
        import feedparser
        results = []
        for url in self.feeds:
            try:
                d = feedparser.parse(url)
                for e in d.entries[:20]:
                    title = getattr(e, "title", "")
                    link = getattr(e, "link", "")
                    summary = getattr(e, "summary", "")
                    item = {
                        "title": clean_text(title),
                        "url": link,
                        "snippet": clean_text(summary),
                        "source": self.name,
                    }
                    item.update(extract_contacts(summary + " " + title))
                    item["score"] = score_lead(item)
                    item["id"] = make_id(link or title)
                    item["created_at"] = datetime.now().isoformat()
                    item["outreach_text"] = generate_outreach(item, "", "to_lessor")
                    results.append(item)
            except Exception as e:
                print(f"[RSS] 解析失败 {url}: {e}")
        return results

# ====================== 抓取管理器 ======================
def build_queries() -> List[str]:
    queries = list(KEYWORDS)
    for domain in TARGET_DOMAINS:
        for kw in ["算力 招标", "智算中心 采购", "GPU 服务器 采购", "AI 计算资源 采购", "算力租赁 招标"]:
            queries.append(f"site:{domain} {kw}")
    return queries

def scrape_all() -> List[Dict]:
    queries = build_queries()
    print(f"[Scrape] 总查询数：{len(queries)}（代理：{'已配置' if PROXY else '未配置'}）")

    connectors: List[Connector] = [
        DuckDuckGoConnector(queries),
        BingConnector(queries),
        BaiduConnector(queries),
        GovTenderConnector(
            tender_keywords=["算力 招标", "智算中心 采购", "GPU 服务器 采购", "AI 计算资源 采购",
                             "算力租赁 招标", "数据中心 服务器 采购"],
            domains=TARGET_DOMAINS,
        ),
        GuangdongDirectConnector(sites=GUANGDONG_SITES, keywords=GUANGDONG_KEYWORDS),
    ]
    if RSS_FEEDS:
        connectors.append(RSSConnector(RSS_FEEDS))

    all_items: List[Dict] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(connectors)) as executor:
        future_to_conn = {executor.submit(c.fetch): c for c in connectors}
        for future in concurrent.futures.as_completed(future_to_conn):
            conn = future_to_conn[future]
            try:
                items = future.result()
                print(f"[Connector] {conn.name} 抓取 {len(items)} 条")
                all_items.extend(items)
            except Exception as e:
                print(f"[Connector] {conn.name} 出错：{e}")

    new_leads = 0
    for it in all_items:
        if not it.get("id"):
            it["id"] = make_id(it.get("url") or it.get("title") or "")
        if lead_exists(it["id"]):
            continue
        save_lead(it)
        new_leads += 1
        try:
            push_new_lead(it)
        except Exception as e:
            print(f"[Push] 失败：{e}")
        print(f"[新线索] score={it['score']} | {it.get('source','')} | {it['title'][:60]}")

    print(f"[Scrape] 本轮新增 {new_leads} 条商机线索")
    return all_items[:new_leads]

# ====================== 钉钉 / 企业微信推送 ======================
def send_webhook(text: str) -> bool:
    if not WEBHOOK_URL:
        return False
    try:
        payload = {"msgtype": "text", "text": {"content": text}}
        requests.post(WEBHOOK_URL, json=payload, timeout=10, proxies=PROXIES)
        return True
    except Exception as e:
        print(f"[Webhook] 推送失败：{e}")
        return False

def push_new_lead(lead: Dict):
    if not WEBHOOK_URL:
        return
    contacts = []
    if lead.get("phone"): contacts.append(f"📱 {lead['phone']}")
    if lead.get("wechat"): contacts.append(f"💬 {lead['wechat']}")
    if lead.get("qq"): contacts.append(f"QQ {lead['qq']}")
    contact_str = " | ".join(contacts) if contacts else "未提取到联系方式"
    msg = (
        f"🆕 新算力商机 [{int(lead['score']*100)}分]\n"
        f"{lead['title']}\n"
        f"{contact_str}\n"
        f"{lead.get('snippet','')[:120]}\n"
        f"{lead.get('url','')}"
    )
    send_webhook(msg)

# ====================== 定时抓取 ======================
_scheduler_running = False
_scheduler_thread: Optional[threading.Thread] = None

def _scheduler_loop():
    print(f"[Scheduler] 定时抓取已启动，间隔 {SCRAPE_INTERVAL_SECONDS//3600} 小时")
    while _scheduler_running:
        try:
            scrape_all()
        except Exception as e:
            print(f"[Scheduler] 抓取出错：{e}")
        time.sleep(SCRAPE_INTERVAL_SECONDS)

def start_scheduler():
    global _scheduler_running, _scheduler_thread
    if _scheduler_running:
        return
    _scheduler_running = True
    _scheduler_thread = threading.Thread(target=_scheduler_loop, daemon=True)
    _scheduler_thread.start()

def stop_scheduler():
    global _scheduler_running
    _scheduler_running = False

# ====================== FastAPI ======================
app = FastAPI(title="GPU Rent Scout Multi-Source")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

init_db()
start_scheduler()

HTML_PAGE = r"""
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>GPU Rent Scout — 多源全网算力商机获取</title>
<style>
  :root {
    --primary: #2563eb;
    --primary-hover: #1d4ed8;
    --bg: #f3f4f6;
    --card: #ffffff;
    --text: #111827;
    --muted: #6b7280;
    --border: #e5e7eb;
    --success: #10b981;
    --warning: #f59e0b;
    --danger: #ef4444;
    --wechat: #07c160;
  }
  * { box-sizing: border-box; }
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", "PingFang SC", "Microsoft YaHei", sans-serif; margin: 0; background: var(--bg); color: var(--text); line-height: 1.5; }
  .container { max-width: 1400px; margin: 0 auto; padding: 24px; }

  header { background: linear-gradient(135deg, #0f172a 0%, #1e293b 100%); color: white; padding: 24px 32px; border-radius: 16px; margin-bottom: 24px; box-shadow: 0 10px 25px -5px rgba(0,0,0,0.1); }
  header h1 { margin: 0 0 8px 0; font-size: 24px; font-weight: 700; }
  header p { margin: 0; opacity: 0.85; font-size: 13px; }

  .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 16px; margin-bottom: 24px; }
  .stat-card { background: var(--card); padding: 20px; border-radius: 12px; border: 1px solid var(--border); box-shadow: 0 1px 3px rgba(0,0,0,0.04); }
  .stat-card .val { font-size: 30px; font-weight: 800; color: var(--primary); margin-bottom: 4px; }
  .stat-card .lbl { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }

  /* 我的微信卡片 */
  .my-wechat { background: linear-gradient(135deg, #f0fdf4 0%, #dcfce7 100%); border: 1px solid #86efac; border-radius: 12px; padding: 16px 20px; margin-bottom: 20px; box-shadow: 0 1px 3px rgba(0,0,0,0.04); display: flex; gap: 16px; align-items: center; flex-wrap: wrap; }
  .my-wechat h2 { margin: 0; font-size: 16px; color: #166534; }
  .wechat-box { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .wechat-box input { padding: 8px 12px; border: 1px solid var(--border); border-radius: 8px; font-size: 14px; outline: none; min-width: 180px; }
  .wechat-box input:focus { border-color: var(--wechat); box-shadow: 0 0 0 3px rgba(7,193,96,0.1); }
  .qr-code { width: 120px; height: 120px; background: white; border: 1px solid var(--border); border-radius: 8px; display: flex; align-items: center; justify-content: center; font-size: 12px; color: var(--muted); }
  .qr-code canvas { width: 100%; height: 100%; border-radius: 6px; }

  .toolbar { background: var(--card); padding: 16px 20px; border-radius: 12px; border: 1px solid var(--border); margin-bottom: 20px; box-shadow: 0 1px 3px rgba(0,0,0,0.04); display: flex; flex-wrap: wrap; gap: 12px; align-items: center; }
  .toolbar > div { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .toolbar .spacer { flex: 1; }
  label { font-size: 12px; color: var(--muted); margin-right: 6px; white-space: nowrap; }
  select, input[type=text] { padding: 8px 12px; border: 1px solid var(--border); border-radius: 8px; font-size: 14px; outline: none; background: var(--card); }
  select:focus, input:focus { border-color: var(--primary); box-shadow: 0 0 0 3px rgba(37,99,235,0.1); }
  button { padding: 8px 16px; border: 1px solid var(--border); border-radius: 8px; background: var(--card); cursor: pointer; font-size: 14px; font-weight: 500; transition: all 0.2s; }
  button:hover { border-color: #cbd5e1; background: #f8fafc; }
  button.primary { background: var(--primary); color: white; border-color: var(--primary); }
  button.primary:hover { background: var(--primary-hover); }
  button.primary:disabled { opacity: 0.6; cursor: not-allowed; }
  button.small { padding: 4px 10px; font-size: 12px; }
  button.succ { background: var(--success); color: white; border-color: var(--success); }
  button.succ:hover { background: #059669; }
  button.succ.wechat { background: var(--wechat); border-color: var(--wechat); }
  button.succ.wechat:hover { background: #06b257; }
  button.warn { background: var(--warning); color: white; border-color: var(--warning); }
  button.warn:hover { background: #d97706; }
  button.danger { background: var(--danger); color: white; border-color: var(--danger); }
  button.danger:hover { background: #dc2626; }
  button.secondary { background: #f3f4f6; color: var(--text); border-color: var(--border); }
  button.secondary:hover { background: #e5e7eb; }
  button.loading { position: relative; color: transparent !important; }
  button.loading::after { content: ""; position: absolute; inset: 50%; translate: -50% -50%; width: 16px; height: 16px; border: 2px solid rgba(255,255,255,0.3); border-top-color: white; border-radius: 50%; animation: spin 0.8s linear infinite; }
  @keyframes spin { to { transform: rotate(360deg); } }

  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(360px, 1fr)); gap: 16px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 18px; box-shadow: 0 1px 3px rgba(0,0,0,0.04); transition: transform 0.2s, box-shadow 0.2s; display: flex; flex-direction: column; }
  .card:hover { transform: translateY(-2px); box-shadow: 0 8px 20px -4px rgba(0,0,0,0.08); }
  .card-header { display: flex; justify-content: space-between; align-items: flex-start; margin-bottom: 10px; }
  .card-title { font-size: 16px; font-weight: 700; margin: 0 0 6px 0; color: var(--text); word-break: break-word; }
  .card-meta { display: flex; gap: 8px; align-items: center; font-size: 12px; color: var(--muted); margin-bottom: 10px; flex-wrap: wrap; }
  .badge { display: inline-flex; align-items: center; gap: 4px; padding: 3px 10px; border-radius: 20px; font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; }
  .badge-score { background: #eff6ff; color: var(--primary); border: 1px solid #bfdbfe; }
  .badge-source { background: #f1f5f9; color: #475569; border: 1px solid var(--border); }
  .badge-status { color: white; padding: 2px 10px; border-radius: 6px; font-size: 11px; font-weight: 600; text-transform: none; }
  .card-snippet { font-size: 13px; color: var(--muted); margin-bottom: 12px; line-height: 1.5; word-break: break-word; }

  .contacts { margin-bottom: 12px; }
  .contact-item { display: flex; align-items: center; gap: 8px; font-size: 13px; margin-bottom: 4px; }
  .contact-item .icon { width: 16px; text-align: center; }
  .contact-item .value { color: var(--primary); word-break: break-all; cursor: pointer; text-decoration: underline; }
  .contact-item .value:hover { color: var(--primary-hover); text-decoration: none; }
  .contact-empty { font-size: 12px; color: var(--muted); font-style: italic; }

  .actions { margin-top: auto; padding-top: 12px; border-top: 1px solid var(--border); display: flex; gap: 8px; flex-wrap: wrap; }

  .empty { text-align: center; padding: 60px 20px; color: var(--muted); }
  .empty h2 { font-size: 18px; margin-bottom: 8px; color: var(--text); }
  .spinner { display: inline-block; width: 24px; height: 24px; border: 3px solid rgba(37,99,235,0.2); border-top-color: var(--primary); border-radius: 50%; animation: spin 0.8s linear infinite; }

  #toast { position: fixed; bottom: 24px; left: 50%; transform: translateX(-50%); background: rgba(15,23,42,0.9); color: white; padding: 10px 18px; border-radius: 8px; display: none; z-index: 1000; font-size: 14px; }

  .modal-overlay { position: fixed; inset: 0; background: rgba(0,0,0,0.4); display: none; z-index: 2000; align-items: center; justify-content: center; backdrop-filter: blur(4px); }
  .modal { background: var(--card); padding: 24px; border-radius: 12px; border: 1px solid var(--border); width: 560px; max-width: 90vw; max-height: 85vh; overflow-y: auto; box-shadow: 0 20px 25px -5px rgba(0,0,0,0.1); }
  .modal h3 { margin: 0 0 12px 0; font-size: 18px; }
  .modal p { font-size: 13px; color: var(--muted); margin-bottom: 16px; }
  .modal textarea { width: 100%; height: 200px; padding: 10px; border: 1px solid var(--border); border-radius: 8px; font-family: inherit; font-size: 13px; outline: none; resize: vertical; }
  .modal textarea:focus { border-color: var(--primary); }
  .modal-actions { display: flex; gap: 10px; justify-content: flex-end; margin-top: 16px; }

  .url-link { color: var(--primary); font-size: 11px; word-break: break-all; text-decoration: none; }
  .url-link:hover { text-decoration: underline; }

  select.status-select { padding: 4px 8px; font-size: 12px; border-radius: 6px; }
  .note-input { width: 100%; padding: 6px 10px; font-size: 12px; border: 1px solid var(--border); border-radius: 6px; margin-top: 6px; }

  .webhook-box { display: flex; gap: 8px; align-items: center; margin-left: auto; flex-wrap: wrap; }
  .webhook-box input { width: 260px; max-width: 40vw; }
</style>
</head>
<body>
<div class="container">
  <header>
    <h1>🖥️ GPU Rent Scout（多源全网版）</h1>
    <p>全网搜索 · 政府招投标平台直接抓取（含广东省各平台） · 行业 RSS 订阅 · 提取联系方式 · 一键生成外展话术</p>
  </header>

  <!-- 我的微信展示区 -->
  <div class="my-wechat">
    <h2>💬 我的微信（客户扫码或搜索添加）</h2>
    <div class="wechat-box">
      <label>微信号：</label>
      <input type="text" id="myWechat" placeholder="输入你的微信号" value="">
      <button class="small succ" onclick="saveMyWechat()">保存</button>
      <button class="small succ wechat" onclick="copyMyWechat()">复制微信号</button>
    </div>
    <div class="qr-code" id="qrCode">
      <div>生成中...</div>
    </div>
    <p style="margin:8px 0 0 0; font-size:12px; color:#166534;">提示：客户可打开微信“发现”→“扫一扫”扫描上方二维码，或直接搜索微信号添加。</p>
  </div>

  <div class="stats" id="stats">
    <div class="stat-card"><div class="val" id="stat-total">-</div><div class="lbl">近7天线索</div></div>
    <div class="stat-card"><div class="val" id="stat-new">-</div><div class="lbl">新增</div></div>
    <div class="stat-card"><div class="val" id="stat-contacted">-</div><div class="lbl">已联系</div></div>
    <div class="stat-card"><div class="val" id="stat-deal">-</div><div class="lbl">已成交</div></div>
  </div>

  <div class="toolbar">
    <div>
      <button class="primary" id="btn-scrape" onclick="scrape()">🔍 启动全网抓取</button>
      <button onclick="loadLeads()">🔄 刷新列表</button>
      <button class="secondary" onclick="exportCsv()">📥 导出 CSV</button>
    </div>
    <div class="webhook-box">
      <label>群机器人 Webhook：</label>
      <input type="text" id="webhookUrl" placeholder="钉钉/企业微信 Webhook URL" value="">
      <button class="small succ" onclick="saveWebhook()">保存</button>
    </div>
    <div style="flex:1; min-width:260px;">
      <label>搜索标题/摘要/电话：</label>
      <input type="text" id="searchInput" placeholder="输入关键词搜索..." onkeypress="if(event.key==='Enter') loadLeads()">
    </div>
    <label>显示天数：</label>
    <select id="days" onchange="loadLeads()">
      <option value="7">近 7 天</option>
      <option value="30">近 30 天</option>
      <option value="90">近 90 天</option>
      <option value="365">全部</option>
    </select>
    <label style="margin-left:8px;">最低评分：</label>
    <select id="minScore" onchange="loadLeads()">
      <option value="0">全部</option>
      <option value="0.3">0.3 及以上</option>
      <option value="0.5">0.5 及以上</option>
    </select>
    <label style="margin-left:8px;">状态：</label>
    <select id="statusFilter" onchange="loadLeads()">
      <option value="">全部状态</option>
      <option value="new">新增</option>
      <option value="contacted">已联系</option>
      <option value="qualified">有意向</option>
      <option value="deal">已成交</option>
      <option value="lost">废弃</option>
    </select>
  </div>

  <div id="toast"></div>

  <div id="grid" class="grid"></div>
  <div id="empty" class="empty" style="display:none;">
    <h2>暂无线索</h2>
    <p>点击“启动全网抓取”开始搜索，或调整筛选条件后再试。</p>
  </div>

  <!-- 算力云商独立模块 -->
  <div id="vendorTab" style="margin-top:40px; border-top:2px solid var(--border); padding-top:24px; background:var(--card); border-radius:12px; border:1px solid var(--border); box-shadow:0 1px 3px rgba(0,0,0,0.04);">
    <div style="padding:20px 24px; border-bottom:1px solid var(--border); display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px;">
      <div>
        <h2 style="margin:0 0 4px 0; font-size:20px; font-weight:700;">☁️ 算力云商模块</h2>
        <p style="margin:0; font-size:13px; color:var(--muted);">独立管理全网算力云服务商，与商机线索完全分离，资源真实性由你把关。</p>
      </div>
      <div style="display:flex; gap:8px;">
        <button class="small primary" onclick="openVendorModal()">➕ 添加云商</button>
        <button class="small secondary" onclick="loadVendors()">🔄 刷新</button>
        <button class="small secondary" onclick="exportVendorsCsv()">📥 导出 CSV</button>
        <button class="small danger" onclick="clearAllVendors()">🗑️ 清空</button>
      </div>
    </div>

    <div style="padding:16px 24px 20px 24px;">
      <div class="toolbar" style="margin-bottom:16px;">
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <label style="font-size:12px; color:var(--muted); margin-right:4px;">地区：</label>
          <select id="vendorRegion" onchange="loadVendors()" style="padding:6px 10px; font-size:13px;">
            <option value="">全部地区</option>
          </select>
          <label style="font-size:12px; color:var(--muted); margin-left:8px; margin-right:4px;">类型：</label>
          <select id="vendorType" onchange="loadVendors()" style="padding:6px 10px; font-size:13px;">
            <option value="">全部类型</option>
          </select>
          <label style="font-size:12px; color:var(--muted); margin-left:8px; margin-right:4px;">跟进：</label>
          <select id="vendorFollow" onchange="loadVendors()" style="padding:6px 10px; font-size:13px;">
            <option value="">全部状态</option>
          </select>
          <label style="font-size:12px; color:var(--muted); margin-left:8px; margin-right:4px;">搜索：</label>
          <input type="text" id="vendorSearch" placeholder="名称/公司/GPU型号" onkeypress="if(event.key==='Enter') loadVendors()" style="padding:6px 10px; font-size:13px;">
          <label style="margin-left:8px; font-size:12px; color:var(--muted);">批量导入：</label>
          <input type="file" id="vendorImportFile" accept=".csv" style="font-size:12px; padding:4px;">
          <button class="small succ" onclick="importVendorsCsv()" style="margin-left:4px;">导入</button>
        </div>
      </div>

      <div id="vendorGrid" class="grid"></div>
      <div id="vendorEmpty" class="empty" style="display:none;">
        <h2>暂无云商</h2>
        <p>点击“添加云商”开始录入，或从商机线索中转化。</p>
      </div>
    </div>
  </div>

  <!-- 云商编辑弹窗 -->
  <div class="modal-overlay" id="vendorModalOverlay"></div>
  <div class="modal" id="vendorModal">
    <h3 id="vendorModalTitle">添加算力云商</h3>
    <form id="vendorForm" style="display:flex; flex-direction:column; gap:12px;">
      <input type="hidden" id="vendorId">
      <div style="display:grid; grid-template-columns: 1fr 1fr; gap:12px;">
        <div><label style="font-size:12px; color:var(--muted);">名称 <span style="color:var(--danger);">*</span></label><input type="text" id="vName" required placeholder="如：灵智云"></div>
        <div><label style="font-size:12px; color:var(--muted);">公司</label><input type="text" id="vCompany" placeholder="如：XX科技有限公司"></div>
      </div>
      <div style="display:grid; grid-template-columns: 1fr 1fr; gap:12px;">
        <div><label style="font-size:12px; color:var(--muted);">网址</label><input type="text" id="vWebsite" placeholder="https://..."></div>
        <div><label style="font-size:12px; color:var(--muted);">地区</label><input type="text" id="vRegion" placeholder="如：广东、北京、全国"></div>
      </div>
      <div style="display:grid; grid-template-columns: 1fr 1fr; gap:12px;">
        <div><label style="font-size:12px; color:var(--muted);">支持 GPU 型号</label><input type="text" id="vGpuModels" placeholder="如：H100, A100, 5090, 4090"></div>
        <div><label style="font-size:12px; color:var(--muted);">价格范围</label><input type="text" id="vPriceRange" placeholder="如：3.5元/卡/小时"></div>
      </div>
      <div style="display:grid; grid-template-columns: 1fr 1fr 1fr; gap:12px;">
        <div><label style="font-size:12px; color:var(--muted);">联系电话</label><input type="text" id="vPhone" placeholder="138..."></div>
        <div><label style="font-size:12px; color:var(--muted);">微信</label><input type="text" id="vWechat"></div>
        <div><label style="font-size:12px; color:var(--muted);">邮箱</label><input type="email" id="vEmail"></div>
      </div>
      <div style="display:grid; grid-template-columns: 1fr 1fr; gap:14px;">
        <div><label style="font-size:12px; color:var(--muted);">跟进状态</label><select id="vFollowStatus" style="width:100%; padding:8px 10px; border:1px solid var(--border); border-radius:8px; font-size:14px; background:var(--card);"><option value="untouched">未联系</option><option value="contacted">已联系</option><option value="negotiating">洽谈中</option><option value="partnered">已合作</option><option value="invalid">已失效</option></select></div>
        <div style="display:flex; align-items:end;"><label style="font-size:12px; color:var(--muted);">源商机ID</label><input type="text" id="vFromLead" placeholder="可留空"></div>
      </div>
      <div>
        <label style="font-size:12px; color:var(--muted);">描述</label>
        <textarea id="vDesc" rows="3" placeholder="简单介绍该云商的特点、优势、资源情况..."></textarea>
      </div>
      <div style="display:flex; gap:8px; justify-content:flex-end;">
        <button type="button" class="secondary" onclick="closeVendorModal()">取消</button>
        <button type="submit" class="primary">保存</button>
      </div>
    </form>
  </div>
  <div class="modal-overlay" id="modalOverlay"></div>
  <div class="modal" id="outreachModal">
    <h3 id="modalTitle">外展话术</h3>
    <p id="modalHint" style="font-size:12px;"></p>
    <textarea id="modalText" readonly></textarea>
    <div class="modal-actions">
      <button class="secondary" onclick="closeModal()">关闭</button>
      <button class="primary" onclick="copyModalText()">复制全部</button>
    </div>
  </div>
</div>

<script src="https://cdn.jsdelivr.net/npm/qrcode@1.5.3/build/qrcode.min.js"></script>
<script>
let currentLeads = [];
let webhookUrl = "";
let myWechat = "";
let modalLeadId = "";
let modalDirection = "";
let qrContainer = null;

// ====================== 云商目录状态 ======================
let vendorData = [];

async function loadVendors() {
  const region = document.getElementById("vendorRegion").value;
  const vendorType = document.getElementById("vendorType").value;
  const followStatus = document.getElementById("vendorFollow").value;
  const search = document.getElementById("vendorSearch").value.trim();
  const grid = document.getElementById("vendorGrid");
  const empty = document.getElementById("vendorEmpty");
  grid.style.display = "none";
  empty.style.display = "none";
  grid.innerHTML = '<div style="grid-column:1/-1; text-align:center; padding:40px;"><div class="spinner"></div> 加载中...</div>';

  let url = `/api/vendors?status=active`;
  if (region) url += `&region=${encodeURIComponent(region)}`;
  if (vendorType) url += `&vendor_type=${encodeURIComponent(vendorType)}`;
  if (followStatus) url += `&follow_status=${encodeURIComponent(followStatus)}`;
  if (search) url += `&search=${encodeURIComponent(search)}`;

  try {
    const data = await api(url);
    vendorData = data;
    renderVendors(data);
    await loadVendorMeta();
  } catch (e) {
    grid.innerHTML = '<div style="grid-column:1/-1; text-align:center; padding:40px; color:var(--danger);">加载失败</div>';
  }
}

async function loadVendorMeta() {
  try {
    const meta = await api("/api/vendor-meta");
    // 地区
    const regions = await api("/api/vendor-regions");
    const selRegion = document.getElementById("vendorRegion");
    const curRegion = selRegion.value;
    selRegion.innerHTML = '<option value="">全部地区</option>';
    for (const r of regions) {
      selRegion.innerHTML += `<option value="${escapeAttr(r)}" ${r===curRegion?'selected':''}>${escapeHtml(r)}</option>`;
    }
    // 类型
    const selType = document.getElementById("vendorType");
    const curType = selType.value;
    selType.innerHTML = '<option value="">全部类型</option>';
    for (const t of meta.vendor_types) {
      selType.innerHTML += `<option value="${escapeAttr(t)}" ${t===curType?'selected':''}>${escapeHtml(t)}</option>`;
    }
    // 跟进状态
    const selFollow = document.getElementById("vendorFollow");
    const curFollow = selFollow.value;
    selFollow.innerHTML = '<option value="">全部状态</option>';
    for (const s of meta.follow_statuses) {
      selFollow.innerHTML += `<option value="${escapeAttr(s)}" ${s===curFollow?'selected':''}>${escapeHtml(meta.follow_labels[s]||s)}</option>`;
    }
  } catch (e) {}
}

const FOLLOW_BADGE_COLOR = {
  "untouched": "#9ca3af",
  "contacted": "#0ea5e9",
  "negotiating": "#f59e0b",
  "partnered": "#10b981",
  "invalid": "#ef4444",
};

function renderVendors(vendors) {
  const grid = document.getElementById("vendorGrid");
  const empty = document.getElementById("vendorEmpty");
  if (!vendors || vendors.length === 0) {
    grid.style.display = "none";
    empty.style.display = "block";
    return;
  }
  empty.style.display = "none";
  grid.style.display = "grid";

  let html = "";
  for (const v of vendors) {
    const followColor = FOLLOW_BADGE_COLOR[v.follow_status] || "#9ca3af";
    html += `
      <div class="card">
        <div class="card-header">
          <div>
            <div class="card-title">${escapeHtml(v.name || "")}</div>
            <div class="card-meta">
              <span class="badge badge-source">${escapeHtml(v.region || "")}</span>
              <span class="badge badge-score" style="background:#f0fdf4; color:#166534; border-color:#86efac;">${escapeHtml(v.vendor_type||"其他")}</span>
              ${v.gpu_models ? `<span class="badge badge-score" style="background:#f8fafc; color:#475569; border-color:#cbd5e1;">GPU: ${escapeHtml(v.gpu_models)}</span>` : ''}
            </div>
          </div>
          <span class="badge-status" style="background:${followColor}22; color:${followColor};">${v.follow_status ? ({"untouched":"未联系","contacted":"已联系","negotiating":"洽谈中","partnered":"已合作","invalid":"已失效"}[v.follow_status]||v.follow_status) : "未联系"}</span>
        </div>
        ${v.company ? `<div class="card-snippet" style="font-size:13px; color:var(--muted);">${escapeHtml(v.company)}</div>` : ''}
        ${v.website ? `<div class="card-meta" style="font-size:11px;"><a class="url-link" href="${escapeHtml(v.website)}" target="_blank" rel="noopener">🔗 官网</a></div>` : ''}
        <div class="contacts">
          ${v.contact_phone ? `<div class="contact-item"><span class="icon">📱</span><span style="font-size:12px;color:var(--muted);">电话：</span><span class="value" onclick="copyText('${escapeJs(v.contact_phone)}')">${escapeHtml(v.contact_phone)}</span></div>` : ''}
          ${v.contact_wechat ? `<div class="contact-item"><span class="icon">💬</span><span style="font-size:12px;color:var(--muted);">微信：</span><span class="value" onclick="copyText('${escapeJs(v.contact_wechat)}')">${escapeHtml(v.contact_wechat)}</span></div>` : ''}
          ${v.contact_email ? `<div class="contact-item"><span class="icon">✉️</span><span style="font-size:12px;color:var(--muted);">邮箱：</span><span class="value" onclick="copyText('${escapeJs(v.contact_email)}')">${escapeHtml(v.contact_email)}</span></div>` : ''}
          ${!v.contact_phone && !v.contact_wechat && !v.contact_email ? '<div class="contact-empty">未填写联系方式</div>' : ''}
        </div>
        <div class="card-meta" style="font-size:12px; color:var(--muted); margin-top:6px;">合作等级：${escapeHtml(v.cooperation_level||"C")} | 跟进状态：${escapeHtml(v.follow_status||"untouched")}</div>
        ${v.description ? `<div style="margin-top:8px; font-size:12px; color:var(--muted);">${escapeHtml(v.description)}</div>` : ''}
        <div class="actions">
          <button class="small primary" onclick="editVendor('${escapeJs(v.id)}')">✏️ 编辑</button>
          <button class="small danger" onclick="deleteVendor('${escapeJs(v.id)}', '${escapeJs(v.name)}')">🗑️ 删除</button>
        </div>
      </div>
    `;
  }
  grid.innerHTML = html;
}

// ====================== 云商弹窗操作 ======================
function openVendorModal(vendor = null) {
  const overlay = document.getElementById("vendorModalOverlay");
  const modal = document.getElementById("vendorModal");
  const title = document.getElementById("vendorModalTitle");
  const form = document.getElementById("vendorForm");

  form.reset();
  document.getElementById("vendorId").value = "";

  if (vendor) {
    title.textContent = "编辑算力云商";
    document.getElementById("vendorId").value = vendor.id;
    document.getElementById("vName").value = vendor.name || "";
    document.getElementById("vCompany").value = vendor.company || "";
    document.getElementById("vWebsite").value = vendor.website || "";
    document.getElementById("vRegion").value = vendor.region || "";
    document.getElementById("vVendorType").value = vendor.vendor_type || "";
    document.getElementById("vCoopLevel").value = vendor.cooperation_level || "";
    document.getElementById("vGpuModels").value = vendor.gpu_models || "";
    document.getElementById("vPriceRange").value = vendor.price_range || "";
    document.getElementById("vPhone").value = vendor.contact_phone || "";
    document.getElementById("vWechat").value = vendor.contact_wechat || "";
    document.getElementById("vEmail").value = vendor.contact_email || "";
    document.getElementById("vFollowStatus").value = vendor.follow_status || "";
    document.getElementById("vFromLead").value = vendor.from_lead_id || "";
    document.getElementById("vDesc").value = vendor.description || "";
  } else {
    title.textContent = "添加算力云商";
  }

  overlay.style.display = "flex";
  modal.style.display = "block";
}

function closeVendorModal() {
  document.getElementById("vendorModalOverlay").style.display = "none";
  document.getElementById("vendorModal").style.display = "none";
}

document.getElementById("vendorForm").onsubmit = async (e) => {
  e.preventDefault();
  const id = document.getElementById("vendorId").value;
  const body = {
    name: document.getElementById("vName").value.trim(),
    company: document.getElementById("vCompany").value.trim(),
    website: document.getElementById("vWebsite").value.trim(),
    region: document.getElementById("vRegion").value.trim(),
    vendor_type: document.getElementById("vVendorType").value.trim(),
    cooperation_level: document.getElementById("vCoopLevel").value.trim(),
    gpu_models: document.getElementById("vGpuModels").value.trim(),
    price_range: document.getElementById("vPriceRange").value.trim(),
    contact_phone: document.getElementById("vPhone").value.trim(),
    contact_wechat: document.getElementById("vWechat").value.trim(),
    contact_email: document.getElementById("vEmail").value.trim(),
    follow_status: document.getElementById("vFollowStatus").value.trim(),
    from_lead_id: document.getElementById("vFromLead").value.trim(),
    description: document.getElementById("vDesc").value.trim(),
    status: "active",
  };
  if (!body.name) { showToast("名称不能为空", "error"); return; }

  try {
    if (id) {
      await api(`/api/vendors/${encodeURIComponent(id)}`, "PATCH", body);
      showToast("云商已更新", "success");
    } else {
      await api("/api/vendors", "POST", body);
      showToast("云商已添加", "success");
    }
    closeVendorModal();
    await loadVendors();
  } catch (err) {
    showToast("保存失败：" + err, "error");
  }
};

async function editVendor(id) {
  const v = vendorData.find(x => x.id === id);
  if (v) openVendorModal(v);
}

async function deleteVendor(id, name) {
  if (!confirm(`确定删除云商 "${name}" 吗？`)) return;
  try {
    await api(`/api/vendors/${encodeURIComponent(id)}`, "DELETE");
    showToast("云商已删除", "success");
    await loadVendors();
  } catch (e) {
    showToast("删除失败：" + e, "error");
  }
}

async function clearAllVendors() {
  if (!confirm("确定要清空所有云商数据吗？此操作不可恢复。")) return;
  try {
    await api("/api/vendors/clear", "DELETE");
    showToast("云商数据已清空", "success");
    await loadVendors();
  } catch (e) {
    showToast("清空失败：" + e, "error");
  }
}

async function exportVendorsCsv() {
  const region = document.getElementById("vendorRegion").value;
  const vendorType = document.getElementById("vendorType").value;
  const followStatus = document.getElementById("vendorFollow").value;
  const search = document.getElementById("vendorSearch").value.trim();
  let url = `/api/vendors/export?status=active`;
  if (region) url += `&region=${encodeURIComponent(region)}`;
  if (vendorType) url += `&vendor_type=${encodeURIComponent(vendorType)}`;
  if (followStatus) url += `&follow_status=${encodeURIComponent(followStatus)}`;
  if (search) url += `&search=${encodeURIComponent(search)}`;
  try {
    const res = await fetch(url);
    if (!res.ok) throw new Error("导出失败");
    const blob = await res.blob();
    const downloadUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = downloadUrl;
    a.download = `cloud_vendors_${new Date().toISOString().slice(0,10)}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(downloadUrl);
    showToast("云商 CSV 已导出", "success");
  } catch (e) {
    showToast("导出失败：" + e, "error");
  }
}

async function importVendorsCsv() {
  const fileInput = document.getElementById("vendorImportFile");
  if (!fileInput.files || fileInput.files.length === 0) {
    showToast("请先选择 CSV 文件", "error");
    return;
  }
  const formData = new FormData();
  formData.append("file", fileInput.files[0]);
  try {
    const res = await fetch("/api/vendors/import", { method: "POST", body: formData });
    const result = await res.json();
    if (!res.ok) {
      showToast("导入失败：" + (result.error || "未知错误"), "error");
      return;
    }
    showToast(`导入完成：新增 ${result.imported} 条，跳过 ${result.skipped} 条`, "success");
    fileInput.value = "";
    await loadVendors();
  } catch (e) {
    showToast("导入失败：" + e, "error");
  }
}

// 点击弹窗外部关闭
document.getElementById("vendorModalOverlay").onclick = (e) => {
  if (e.target === document.getElementById("vendorModalOverlay")) closeVendorModal();
};

// ====================== 原有逻辑（保留） ======================
async function api(path, method = "GET", body = null) {
  const opts = { method, headers: {} };
  if (body) { opts.headers["Content-Type"] = "application/json"; opts.body = JSON.stringify(body); }
  const res = await fetch(path, opts);
  if (!res.ok) throw new Error("HTTP " + res.status);
  return res.json();
}

function showToast(msg, type = "info") {
  const t = document.getElementById("toast");
  t.textContent = msg;
  t.style.background = type === "success" ? "#10b981" : type === "error" ? "#ef4444" : "rgba(15,23,42,0.9)";
  t.style.display = "block";
  setTimeout(() => { t.style.display = "none"; }, 2500);
}

async function loadStats() {
  try {
    const data = await api("/api/stats");
    document.getElementById("stat-total").textContent = data.total_7d || 0;
    document.getElementById("stat-new").textContent = data.by_status?.new || 0;
    document.getElementById("stat-contacted").textContent = data.by_status?.contacted || 0;
    document.getElementById("stat-deal").textContent = data.by_status?.deal || 0;
  } catch (e) {}
}

async function scrape() {
  const btn = document.getElementById("btn-scrape");
  btn.disabled = true;
  btn.classList.add("loading");
  btn.textContent = "⏳ 抓取中（全网+招投标+广东省）...";
  try {
    const data = await api("/api/scrape", "POST");
    showToast(`抓取完成，新增 ${data.count || 0} 条线索`, "success");
    await loadLeads();
    await loadStats();
  } catch (e) {
    showToast("抓取失败：" + e, "error");
  } finally {
    btn.disabled = false;
    btn.classList.remove("loading");
    btn.textContent = "🔍 启动全网抓取";
  }
}

async function loadLeads() {
  const days = document.getElementById("days").value;
  const minScore = document.getElementById("minScore").value;
  const status = document.getElementById("statusFilter").value;
  const search = document.getElementById("searchInput").value.trim();
  const grid = document.getElementById("grid");
  const empty = document.getElementById("empty");
  grid.style.display = "none";
  empty.style.display = "none";
  grid.innerHTML = '<div style="grid-column:1/-1; text-align:center; padding:40px;"><div class="spinner"></div> 加载中...</div>';

  let url = `/api/leads?days=${days}&min_score=${minScore}&limit=1000`;
  if (status) url += `&status=${status}`;
  if (search) url += `&search=${encodeURIComponent(search)}`;

  try {
    const data = await api(url);
    currentLeads = data;
    render(data);
    await loadStats();
  } catch (e) {
    grid.innerHTML = '<div style="grid-column:1/-1; text-align:center; padding:40px; color:var(--danger);">加载失败，请重试</div>';
  }
}

function scoreColor(s) {
  s = parseFloat(s);
  if (s >= 0.6) return "#10b981";
  if (s >= 0.3) return "#f59e0b";
  return "#ef4444";
}
function statusColor(s) {
  const m = { new:"#2563eb", contacted:"#0ea5e9", qualified:"#10b981", deal:"#8b5cf6", lost:"#9ca3af" };
  return m[s] || "#9ca3af";
}

function render(leads) {
  const grid = document.getElementById("grid");
  const empty = document.getElementById("empty");
  if (!leads || leads.length === 0) {
    grid.style.display = "none";
    empty.style.display = "block";
    return;
  }
  empty.style.display = "none";
  grid.style.display = "grid";

  let html = "";
  for (const l of leads) {
    const contacts = [];
    if (l.phone) contacts.push({icon:"📱", label:"电话", value:l.phone});
    if (l.wechat) contacts.push({icon:"💬", label:"微信", value:l.wechat});
    if (l.qq) contacts.push({icon:"🆔", label:"QQ", value:l.qq});
    if (l.email) contacts.push({icon:"✉️", label:"邮箱", value:l.email});
    const contactHtml = contacts.length
      ? contacts.map(c => `
          <div class="contact-item">
            <span class="icon">${c.icon}</span>
            <span style="font-size:12px;color:var(--muted);">${c.label}：</span>
            <span class="value" onclick="copyText('${escapeJs(c.value)}')" title="点击复制">${escapeHtml(c.value)}</span>
          </div>
        `).join("")
      : '<div class="contact-empty">未提取到联系方式</div>';

    const timeStr = l.created_at ? new Date(l.created_at).toLocaleString("zh-CN") : "";
    const labels = { new:"新增", contacted:"已联系", qualified:"有意向", deal:"已成交", lost:"废弃" };
    const statusLabel = labels[l.status] || l.status;
    const scorePercent = (l.score * 100).toFixed(0);
    const scoreCol = scoreColor(l.score);

    html += `
      <div class="card">
        <div class="card-header">
          <div>
            <div class="card-title">${escapeHtml(l.title || "")}</div>
            <div class="card-meta">
              <span class="badge badge-source">${escapeHtml(l.source || "")}</span>
              <span class="badge badge-score" style="background:${scoreCol}22; color:${scoreCol}; border-color:${scoreCol}44;">${scorePercent}分</span>
            </div>
          </div>
          <span class="badge-status" style="background:${statusColor(l.status)}22; color:${statusColor(l.status)};">${statusLabel}</span>
        </div>

        <div class="card-snippet">${escapeHtml(l.snippet || "")}</div>
        ${l.url ? `<div class="card-meta" style="font-size:11px;"><a class="url-link" href="${escapeHtml(l.url)}" target="_blank" rel="noopener">🔗 查看原文链接</a></div>` : ''}

        <div class="contacts">${contactHtml}</div>

        <div class="actions">
          <button class="small primary" onclick="openModal('${escapeJs(l.id)}', 'lessor')" title="联系出租方">话术-出租</button>
          <button class="small primary" onclick="openModal('${escapeJs(l.id)}', 'lessee')" title="联系求租方">话术-求租</button>
          ${l.phone ? `<button class="small succ" onclick="location.href='tel:${l.phone}'">📞 拨打</button>` : ''}
          ${l.wechat ? `<button class="small succ" onclick="copyText('${escapeJs(l.wechat)}')">复制微信</button>` : ''}
          ${myWechat ? `<button class="small succ wechat" onclick="copyText('${escapeJs(myWechat)}')">💬 加我微信</button>` : ''}
        </div>

        <div style="margin-top:10px; padding-top:10px; border-top:1px solid var(--border);">
          <select class="status-select" id="statusSel-${l.id}" onchange="updateStatus('${escapeJs(l.id)}', this.value)">
            <option value="new" ${l.status==='new'?'selected':''}>新增</option>
            <option value="contacted" ${l.status==='contacted'?'selected':''}>已联系</option>
            <option value="qualified" ${l.status==='qualified'?'selected':''}>有意向</option>
            <option value="deal" ${l.status==='deal'?'selected':''}>已成交</option>
            <option value="lost" ${l.status==='lost'?'selected':''}>废弃</option>
          </select>
          <input type="text" id="note-${l.id}" class="note-input" placeholder="添加备注..." value="${escapeAttr(l.notes||'')}">
          <button class="small succ" onclick="saveNote('${escapeJs(l.id)}')">保存</button>
        </div>
      </div>
    `;
  }
  grid.innerHTML = html;
}

async function openModal(id, direction) {
  modalLeadId = id;
  modalDirection = direction;
  document.getElementById("modalOverlay").style.display = "flex";
  document.getElementById("modalTitle").textContent = direction === "lessor" ? "📝 联系出租方话术" : "📝 联系求租方话术";
  document.getElementById("modalHint").textContent = "点击下方“复制全部”按钮，直接粘贴到微信/邮件发送";
  document.getElementById("modalText").value = "加载中...";
  try {
    const res = await api(`/api/outreach/${encodeURIComponent(id)}?direction=${direction}&my_wechat=${encodeURIComponent(myWechat)}`);
    document.getElementById("modalText").value = res.outreach || "";
  } catch (e) {
    document.getElementById("modalText").value = "获取话术失败：" + e;
  }
}

function closeModal() {
  document.getElementById("modalOverlay").style.display = "none";
}

async function copyModalText() {
  const text = document.getElementById("modalText").value;
  try {
    await navigator.clipboard.writeText(text);
    showToast("话术已复制到剪贴板", "success");
    closeModal();
  } catch (e) {
    showToast("复制失败：" + e, "error");
  }
}

function copyText(text) {
  navigator.clipboard.writeText(text);
  showToast("已复制：" + text);
}

async function updateStatus(id, status) {
  try {
    await api(`/api/leads/${encodeURIComponent(id)}/status`, "PATCH", { status });
    showToast("状态已更新");
    loadLeads();
    await loadStats();
  } catch (e) {
    showToast("更新失败：" + e, "error");
  }
}

async function saveNote(id) {
  const note = document.getElementById("note-" + id).value;
  try {
    await api(`/api/leads/${encodeURIComponent(id)}/status`, "PATCH", { status: null, notes: note });
    showToast("备注已保存", "success");
  } catch (e) {
    showToast("保存失败：" + e, "error");
  }
}

async function saveWebhook() {
  const url = document.getElementById("webhookUrl").value.trim();
  webhookUrl = url;
  localStorage.setItem("gpu_webhook", url);
  showToast(url ? "Webhook 已保存" : "Webhook 已清空");
}

async function saveMyWechat() {
  const w = document.getElementById("myWechat").value.trim();
  myWechat = w;
  localStorage.setItem("gpu_my_wechat", w);
  if (w) {
    generateQRCode(w);
    showToast("微信号已保存，二维码已生成", "success");
  } else {
    document.getElementById("qrCode").innerHTML = "<div>未配置微信号</div>";
    showToast("微信号已清空");
  }
}

function copyMyWechat() {
  if (!myWechat) {
    showToast("尚未配置微信号");
    return;
  }
  copyText(myWechat);
}

function generateQRCode(text) {
  const el = document.getElementById("qrCode");
  el.innerHTML = "";
  try {
    QRCode.toCanvas(text, { width: 120, margin: 2, color: { dark: "#07c160", light: "#ffffff" } }, (err, canvas) => {
      if (err) {
        el.innerHTML = "<div>二维码生成失败</div>";
        return;
      }
      el.appendChild(canvas);
    });
  } catch (e) {
    el.innerHTML = "<div>二维码生成失败</div>";
  }
}

async function exportCsv() {
  const days = document.getElementById("days").value;
  const minScore = document.getElementById("minScore").value;
  const status = document.getElementById("statusFilter").value;
  const search = document.getElementById("searchInput").value.trim();
  let url = `/api/export?days=${days}&min_score=${minScore}`;
  if (status) url += `&status=${status}`;
  if (search) url += `&search=${encodeURIComponent(search)}`;
  try {
    const res = await fetch(url);
    if (!res.ok) throw new Error("导出失败");
    const blob = await res.blob();
    const downloadUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = downloadUrl;
    a.download = `gpu_leads_${new Date().toISOString().slice(0,10)}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(downloadUrl);
    showToast("CSV 已导出", "success");
  } catch (e) {
    showToast("导出失败：" + e, "error");
  }
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":"&#39;"}[c]));
}
function escapeJs(s) { return String(s).replace(/'/g, "\\'"); }
function escapeAttr(s) { return String(s).replace(/"/g, "&quot;"); }

(async () => {
  const savedWebhook = localStorage.getItem("gpu_webhook");
  if (savedWebhook) { document.getElementById("webhookUrl").value = savedWebhook; webhookUrl = savedWebhook; }

  const savedWechat = localStorage.getItem("gpu_my_wechat");
  if (savedWechat) {
    document.getElementById("myWechat").value = savedWechat;
    myWechat = savedWechat;
    generateQRCode(savedWechat);
  }

  await loadLeads();
  await loadStats();
  setInterval(loadLeads, 60 * 1000);
  document.getElementById("modalOverlay").onclick = (e) => { if (e.target === document.getElementById("modalOverlay")) closeModal(); };
})();
</script>
</body>
</html>
"""

@app.get("/", response_class=HTMLResponse)
async def index():
    return HTML_PAGE

@app.post("/api/scrape")
async def scrape_endpoint():
    new_leads = scrape_all()
    return {"count": len(new_leads)}

@app.get("/api/leads")
async def leads_endpoint(
    days: int = Query(7, ge=1, le=365),
    min_score: float = Query(0.0, ge=0.0, le=1.0),
    status: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
):
    return get_leads(days=days, min_score=min_score, status=status, search=search)

@app.get("/api/stats")
async def stats_endpoint():
    return get_stats()

@app.patch("/api/leads/{lead_id}/status")
async def lead_status_endpoint(
    lead_id: str = Path(...),
    body: Dict = Body(default={}),
):
    status = body.get("status")
    notes = body.get("notes")
    if status is None and notes is None:
        return JSONResponse({"error": "need status or notes"}, status_code=400)
    ok = True
    if status is not None:
        ok = update_lead_status(lead_id, status, notes)
        if not ok:
            return JSONResponse({"error": "not found or invalid status"}, status_code=404)
    if notes is not None and status is None:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("UPDATE leads SET notes=? WHERE id=?", (notes, lead_id))
        conn.commit()
        conn.close()
    return {"ok": True}

@app.get("/api/outreach/{lead_id}")
async def outreach_endpoint(lead_id: str, direction: str = Query("lessor"), my_wechat: str = Query("")):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT title, snippet, phone, wechat, qq, email, source, url FROM leads WHERE id=?", (lead_id,))
    row = c.fetchone()
    conn.close()
    if not row:
        return JSONResponse({"error": "not found"}, status_code=404)
    lead = {
        "title": row[0] or "",
        "snippet": row[1] or "",
        "phone": row[2] or "",
        "wechat": row[3] or "",
        "qq": row[4] or "",
        "email": row[5] or "",
        "source": row[6] or "",
        "url": row[7] or "",
    }
    text = generate_outreach(lead, my_wechat, "to_lessor" if direction == "lessor" else "to_lessee")
    return {"outreach": text}

@app.get("/api/export")
async def export_endpoint(
    days: int = Query(7, ge=1, le=365),
    min_score: float = Query(0.0, ge=0.0, le=1.0),
    status: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
):
    csv_text = export_csv(days=days, min_score=min_score, status=status, search=search)
    return StreamingResponse(
        iter([csv_text]),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="gpu_leads.csv"'}
    )

# ====================== 算力云商独立模块 API ======================
@app.get("/api/vendors")
async def vendors_endpoint(
    region: Optional[str] = Query(None),
    status: str = Query("active"),
    vendor_type: Optional[str] = Query(None),
    follow_status: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
):
    return get_vendors(
        region=region, status=status, vendor_type=vendor_type,
        follow_status=follow_status, search=search
    )

@app.get("/api/vendor-regions")
async def vendor_regions_endpoint():
    return get_vendor_regions()

@app.get("/api/vendor-meta")
async def vendor_meta_endpoint():
    return {
        "vendor_types": VENDOR_TYPES,
        "follow_statuses": FOLLOW_STATUSES,
        "follow_labels": FOLLOW_LABELS,
        "cooperation_levels": COOPERATION_LEVELS,
    }

@app.post("/api/vendors")
async def create_vendor_endpoint(body: Dict = Body(...)):
    vid = body.get("id") or make_id(body.get("name", ""))
    if vendor_exists(vid):
        return JSONResponse({"error": "vendor exists"}, status_code=400)
    vendor = {
        "id": vid,
        "name": body.get("name", ""),
        "company": body.get("company", ""),
        "website": body.get("website", ""),
        "region": body.get("region", ""),
        "vendor_type": body.get("vendor_type", "其他"),
        "gpu_models": body.get("gpu_models", ""),
        "price_range": body.get("price_range", ""),
        "contact_phone": body.get("contact_phone", ""),
        "contact_wechat": body.get("contact_wechat", ""),
        "contact_email": body.get("contact_email", ""),
        "description": body.get("description", ""),
        "status": body.get("status", "active"),
        "follow_status": body.get("follow_status", "untouched"),
        "cooperation_level": body.get("cooperation_level", "C"),
        "from_lead_id": body.get("from_lead_id", ""),
        "created_at": datetime.now().isoformat(),
        "updated_at": datetime.now().isoformat(),
    }
    save_vendor(vendor)
    return {"ok": True, "id": vid}

@app.patch("/api/vendors/{vendor_id}")
async def update_vendor_endpoint(vendor_id: str = Path(...), body: Dict = Body(...)):
    ok = update_vendor(vendor_id, body)
    if not ok:
        return JSONResponse({"error": "not found"}, status_code=404)
    return {"ok": True}

@app.delete("/api/vendors/clear")
async def clear_vendors_endpoint():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM cloud_vendors")
    conn.commit()
    count = c.rowcount
    conn.close()
    return {"ok": True, "deleted": count}

@app.delete("/api/vendors/{vendor_id}")
async def delete_vendor_endpoint(vendor_id: str = Path(...)):
    ok = delete_vendor(vendor_id)
    if not ok:
        return JSONResponse({"error": "not found"}, status_code=404)
    return {"ok": True}

@app.get("/api/vendors/export")
async def export_vendors_endpoint(
    region: Optional[str] = Query(None),
    status: str = Query("active"),
    vendor_type: Optional[str] = Query(None),
    follow_status: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
):
    csv_text = export_vendors_csv(
        region=region, status=status, vendor_type=vendor_type,
        follow_status=follow_status, search=search
    )
    return StreamingResponse(
        iter([csv_text]),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="cloud_vendors.csv"'}
    )

@app.post("/api/vendors/import")
async def import_vendors_endpoint(file: UploadFile = File(...)):
    content = await file.read()
    csv_text = content.decode("utf-8")
    result = import_vendors_csv(csv_text)
    if not result.get("ok"):
        return JSONResponse(result, status_code=400)
    return result

@app.post("/api/leads/{lead_id}/to-vendor")
async def lead_to_vendor_endpoint(lead_id: str = Path(...), body: Dict = Body(...)):
    """将一条商机线索转化为云商（单独模块），保留原商机不变"""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id,title,url,source,snippet,phone,wechat,qq,email FROM leads WHERE id=?", (lead_id,))
    row = c.fetchone()
    conn.close()
    if not row:
        return JSONResponse({"error": "lead not found"}, status_code=404)
    lead = {
        "title": row[1] or "", "url": row[2] or "", "source": row[3] or "",
        "snippet": row[4] or "", "phone": row[5] or "", "wechat": row[6] or "",
        "qq": row[7] or "", "email": row[8] or "",
    }
    vid = make_id(lead["url"] or lead["title"])
    if vendor_exists(vid):
        return JSONResponse({"error": "vendor exists"}, status_code=400)
    vendor = {
        "id": vid,
        "name": body.get("name") or lead["title"],
        "company": body.get("company", ""),
        "website": lead["url"],
        "region": body.get("region", ""),
        "vendor_type": body.get("vendor_type", "其他"),
        "gpu_models": body.get("gpu_models", ""),
        "price_range": body.get("price_range", ""),
        "contact_phone": lead["phone"],
        "contact_wechat": lead["wechat"],
        "contact_email": lead["email"],
        "description": f"源自商机：{lead['title']} | {lead['snippet'][:200]}",
        "status": "active",
        "follow_status": "untouched",
        "cooperation_level": "C",
        "from_lead_id": lead_id,
        "created_at": datetime.now().isoformat(),
        "updated_at": datetime.now().isoformat(),
    }
    save_vendor(vendor)
    return {"ok": True, "id": vid}

if __name__ == "__main__":
    print("启动 GPU Rent Scout 多源全网版（含广东省平台 + 微信展示），访问 http://127.0.0.1:8000")
    uvicorn.run(app, host="0.0.0.0", port=8000)