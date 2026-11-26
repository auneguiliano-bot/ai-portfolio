"""
GPU Rent Scout - 5090 / Pro6000 服务器出租与需求全自动商机获取系统
后端：FastAPI + SQLite
前端：内嵌单页 HTML（无需额外前端工程）
功能：
  1. 抓取公开信息源中的 5090 / Pro6000 / 4090 等 GPU 服务器出租/求租线索
  2. 提取电话、微信、QQ、邮箱等联系方式
  3. 自动评分、入库、去重
  4. 网页展示高分线索，支持“一键复制外展话术 / 拨打电话 / 添加微信”
"""

import re
import hashlib
import sqlite3
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from urllib.parse import quote

import requests
from bs4 import BeautifulSoup
from fastapi import FastAPI, Form, Query
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

# ====================== 配置 ======================
DB_PATH = "gpu_rent_leads.db"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

# 搜索关键词（可在前端或代码中增删）
KEYWORDS = [
    "5090 服务器出租",
    "RTX 5090 租赁",
    "Pro6000 服务器出租",
    "4090 服务器出租",
    "GPU 服务器出租",
    "AI 服务器租赁",
    "算力服务器出租",
    "5090 云服务器",
    "显卡服务器出租",
]

# 抓取目标：DuckDuckGo HTML（相对轻量，适合原型）
SEARCH_URL_TEMPLATE = "https://html.duckduckgo.com/html/?q={query}"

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
            outreach_text TEXT
        )
    """)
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
        (id,title,url,source,snippet,phone,wechat,qq,email,score,status,created_at,outreach_text)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (
        lead["id"], lead["title"], lead["url"], lead["source"], lead.get("snippet",""),
        lead.get("phone",""), lead.get("wechat",""), lead.get("qq",""), lead.get("email",""),
        lead["score"], lead["status"], lead["created_at"], lead.get("outreach_text","")
    ))
    conn.commit()
    conn.close()

def get_leads(days: int = 7, min_score: float = 0.0, limit: int = 100) -> List[Dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    since = (datetime.now() - timedelta(days=days)).isoformat()
    c.execute("""
        SELECT id,title,url,source,snippet,phone,wechat,qq,email,score,status,created_at,outreach_text
        FROM leads
        WHERE created_at >= ? AND score >= ?
        ORDER BY score DESC, created_at DESC
        LIMIT ?
    """, (since, min_score, limit))
    rows = c.fetchall()
    conn.close()
    cols = ["id","title","url","source","snippet","phone","wechat","qq","email","score","status","created_at","outreach_text"]
    return [dict(zip(cols, r)) for r in rows]

# ====================== 工具函数 ======================
def make_id(url_or_title: str) -> str:
    return hashlib.md5(url_or_title.encode("utf-8")).hexdigest()

def clean_text(t: Optional[str]) -> str:
    if not t:
        return ""
    return re.sub(r"\s+", " ", t).strip()

def extract_contacts(text: str) -> Dict[str, str]:
    """从文本中提取常见联系方式"""
    result = {"phone": "", "wechat": "", "qq": "", "email": ""}
    if not text:
        return result

    # 手机号
    m = re.search(r"(?:(?:\+86|86)[\s-]?)?(1[3-9]\d{9})", text)
    if m:
        result["phone"] = m.group(1)

    # 邮箱
    m = re.search(r"[\w\.-]+@[\w\.-]+\.\w+", text)
    if m:
        result["email"] = m.group(0)

    # QQ
    m = re.search(r"(?:QQ[:：]?\s*)([1-9]\d{4,11})", text, re.IGNORECASE)
    if m:
        result["qq"] = m.group(1)

    # 微信（尝试提取“微信/WeChat/WX”后面的内容）
    m = re.search(r"(?:微信|WeChat|WX)[:：]?\s*([\u4e00-\u9fa5a-zA-Z0-9_-]{5,30})", text, re.IGNORECASE)
    if m:
        result["wechat"] = m.group(1)

    return result

def score_lead(item: Dict) -> float:
    """简单评分：关键词命中、有联系方式、平台权重"""
    text = (item.get("title","") + " " + item.get("snippet","")).lower()
    score = 0.0

    # 关键词命中
    kw_hits = sum(1 for k in KEYWORDS if k.lower() in text)
    score += min(kw_hits, 3) * 0.2

    # 有联系方式加分
    contacts = extract_contacts(item.get("snippet","") + " " + item.get("title",""))
    if contacts["phone"] or contacts["wechat"] or contacts["qq"]:
        score += 0.3

    # 出租/求租意向词
    if any(w in text for w in ["出租", "租赁", "租", "求租", "rent", "rental", "lease"]):
        score += 0.2

    # 时间新鲜（近一周内抓取默认高分）
    score += 0.3

    return round(min(score, 1.0), 2)

def generate_outreach(lead: Dict, direction: str = "to_lessor") -> str:
    """
    direction:
      - to_lessor: 我们联系出租方（想租客户的机器）
      - to_lessee: 我们联系求租方（客户想租我们的机器）
    """
    company = clean_text(lead.get("title",""))[:30] or "该客户"
    contact = lead.get("phone") or lead.get("wechat") or lead.get("qq") or "对方"

    if direction == "to_lessor":
        # 我们是租客，联系出租方（对方有5090/Pro6000机器出租）
        return f"""您好，{company}

我看到您发布的关于 {lead.get('title','')} 的信息，我们有长期稳定的 GPU 服务器用量需求（特别是 5090 / Pro6000 等高端卡）。

请问您目前的机器是否还有空闲？可否提供配置、机房地点、按小时或按月的租金价格，以及测试 IP？

方便的话，可加我微信或电话沟通：{contact}

期待回复，谢谢。

—— [你的姓名 / 公司名称]"""
    else:
        # 我们是出租方，联系求租客户（对方在找机器）
        return f"""您好，{company}

注意到您近期在寻找 {lead.get('title','')} 相关的算力资源。

我们提供弹性 GPU 服务器租赁，支持 5090、4090、Pro6000 等卡型，按小时/按月计费，可快速交付，适合 AI 训练、渲染、推理部署等场景。

贵司当前的算力规模和使用时长大概是多少？可否安排简短沟通？

联系方式：{contact}

祝工作顺利。

—— [你的姓名 / 公司名称]"""

# ====================== 抓取模块 ======================
def fetch_html(url: str) -> str:
    try:
        resp = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=15)
        resp.raise_for_status()
        return resp.text
    except Exception as e:
        print(f"[Fetch] 失败 {url}: {e}")
        return ""

def scrape_duckduckgo(query: str) -> List[Dict]:
    url = SEARCH_URL_TEMPLATE.format(query=quote(query))
    html = fetch_html(url)
    if not html:
        return []

    soup = BeautifulSoup(html, "html.parser")
    results = []
    for res in soup.select(".result")[:10]:
        a = res.select_one("a.result__a")
        snippet = res.select_one(".result__snippet")
        if not a:
            continue
        title = clean_text(a.get_text(" ", strip=True))
        link = a.get("href", "")
        # DuckDuckGo 重定向链接处理（简化）
        if link.startswith("//"):
            link = "https:" + link
        snip = clean_text(snippet.get_text(" ", strip=True)) if snippet else ""

        item = {
            "title": title,
            "url": link,
            "snippet": snip,
            "source": "DuckDuckGo",
        }
        contacts = extract_contacts(snip + " " + title)
        item.update(contacts)
        item["score"] = score_lead(item)
        item["id"] = make_id(link or title)
        item["created_at"] = datetime.now().isoformat()
        item["outreach_text"] = generate_outreach(item, "to_lessor")
        results.append(item)
    return results

def scrape_all() -> List[Dict]:
    all_leads = []
    for kw in KEYWORDS:
        print(f"[Scrape] 搜索关键词：{kw}")
        try:
            items = scrape_duckduckgo(kw)
            for it in items:
                if not lead_exists(it["id"]):
                    save_lead(it)
                    all_leads.append(it)
            print(f"    新增 {len(items)} 条")
        except Exception as e:
            print(f"    错误：{e}")
    return all_leads

# ====================== FastAPI 应用 ======================
app = FastAPI(title="GPU Rent Scout")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

init_db()

HTML_PAGE = r"""
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>5090 / Pro6000 服务器出租商机获取</title>
<style>
  * { box-sizing: border-box; }
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", "PingFang SC", "Microsoft YaHei", sans-serif; margin: 0; background: #f5f7fa; color: #1f2933; }
  .container { max-width: 1200px; margin: 0 auto; padding: 20px; }
  header { background: #0f172a; color: white; padding: 16px 24px; border-radius: 12px 12px 0 0; margin-bottom: 20px; }
  header h1 { margin: 0; font-size: 20px; }
  header p { margin: 4px 0 0; opacity: 0.85; font-size: 13px; }
  .toolbar { display: flex; gap: 10px; margin-bottom: 16px; flex-wrap: wrap; align-items: center; }
  input[type=text], input[type=number], select { padding: 8px 12px; border: 1px solid #d1d5db; border-radius: 8px; font-size: 14px; outline: none; }
  button { padding: 8px 16px; border: 1px solid #d1d5db; border-radius: 8px; background: white; cursor: pointer; font-size: 14px; }
  button.primary { background: #2563eb; color: white; border-color: #2563eb; }
  button.primary:hover { background: #1d4ed8; }
  button.danger { background: #dc2626; color: white; border-color: #dc2626; }
  button.danger:hover { background: #b91c1c; }
  button.small { padding: 4px 8px; font-size: 12px; }
  table { width: 100%; border-collapse: collapse; background: white; border-radius: 10px; overflow: hidden; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }
  th, td { padding: 12px 14px; text-align: left; border-bottom: 1px solid #e5e7bb; font-size: 14px; }
  th { background: #f8fafc; font-weight: 600; color: #475569; position: sticky; top: 0; z-index: 1; }
  tr:hover { background: #f1f5f9; }
  .score { font-weight: 700; padding: 2px 8px; border-radius: 4px; }
  .score-high { background: #dcfce7; color: #166534; }
  .score-mid { background: #fef9c3; color: #713f12; }
  .score-low { background: #fee2e2; color: #991b1b; }
  .contact { word-break: break-all; font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 13px; color: #1e40af; }
  .contact::before { content: ""; }
  .actions button { margin-right: 6px; margin-bottom: 4px; }
  .tag { display: inline-block; padding: 1px 6px; border-radius: 4px; font-size: 11px; background: #e2e8f0; color: #475569; margin-right: 4px; }
  .status-new { color: #2563eb; font-weight: 600; }
  .pill { display: inline-block; padding: 2px 8px; border-radius: 10px; font-size: 12px; background: #e0e7ff; color: #1d4ed8; margin-right: 6px; }
  .empty { text-align: center; padding: 40px; color: #6b7280; }
  .toast { position: fixed; bottom: 20px; left: 50%; transform: translateX(-50%); background: #111827; color: white; padding: 10px 16px; border-radius: 8px; display: none; z-index: 1000; }
  .muted { color: #6b7280; font-size: 12px; }
</style>
</head>
<body>
<div class="container">
  <header>
    <h1>🖥️ GPU Rent Scout — 5090 / Pro6000 服务器出租商机获取</h1>
    <p>全网抓取出租与求租信息 · 提取联系方式 · 一键生成外展话术 · 仅供商业线索参考，请遵守当地法规</p>
  </header>

  <div class="toolbar">
    <button class="primary" onclick="scrape()">🔍 立即抓取全网线索</button>
    <button onclick="loadLeads()">🔄 刷新列表</button>
    <label style="margin-left:auto; font-size:13px; color:#6b7280;">显示天数：
      <select id="days" onchange="loadLeads()">
        <option value="7">近 7 天</option>
        <option value="30">近 30 天</option>
        <option value="90">近 90 天</option>
      </select>
    </label>
    <label style="margin-left:10px; font-size:13px; color:#6b7280;">最低评分：
      <select id="minScore" onchange="loadLeads()">
        <option value="0">全部</option>
        <option value="0.3">0.3 及以上</option>
        <option value="0.5">0.5 及以上</option>
      </select>
    </label>
  </div>

  <div id="toast" class="toast"></div>

  <table id="leadsTable">
    <thead>
      <tr>
        <th style="width:60px;">评分</th>
        <th style="width:220px;">标题 / 平台</th>
        <th style="width:200px;">联系方式</th>
        <th style="width:260px;">摘要</th>
        <th style="width:120px;">抓取时间</th>
        <th style="width:200px;">操作</th>
      </tr>
    </thead>
    <tbody id="tbody"></tbody>
  </table>
</div>

<div class="toast" id="toast"></div>

<script>
let currentLeads = [];

async function api(path, method = "GET", body = null) {
  const opts = { method, headers: {} };
  if (body) opts.headers["Content-Type"] = "application/json";
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(path, opts);
  return res.json();
}

async function scrape() {
  const btn = document.querySelector('button.primary');
  btn.disabled = true;
  btn.textContent = "⏳ 抓取中...";
  try {
    const data = await api("/api/scrape", "POST");
    showToast(`抓取完成，新增 ${data.count || 0} 条线索`);
    await loadLeads();
  } catch (e) {
    showToast("抓取失败：" + e);
  } finally {
    btn.disabled = false;
    btn.textContent = "🔍 立即抓取全网线索";
  }
}

async function loadLeads() {
  const days = document.getElementById("days").value;
  const minScore = document.getElementById("minScore").value;
  const tbody = document.getElementById("tbody");
  tbody.innerHTML = '<tr><td colspan="6" class="empty">加载中...</td></tr>';

  try {
    const data = await api(`/api/leads?days=${days}&min_score=${minScore}`);
    currentLeads = data;
    render(data);
  } catch (e) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty">加载失败</td></tr>';
  }
}

function scoreClass(s) {
  s = parseFloat(s);
  if (s >= 0.6) return "score-high";
  if (s >= 0.3) return "score-mid";
  return "score-low";
}

function render(leads) {
  const tbody = document.getElementById("tbody");
  if (!leads || leads.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty">暂无线索，点击“立即抓取全网线索”开始搜索</td></tr>';
    return;
  }

  let html = "";
  for (const l of leads) {
    const contacts = [];
    if (l.phone) contacts.push(`📱 ${l.phone}`);
    if (l.wechat) contacts.push(`💬 微信 ${l.wechat}`);
    if (l.qq) contacts.push(`QQ ${l.qq}`);
    if (l.email) contacts.push(`✉️ ${l.email}`);
    const contactHtml = contacts.length ? contacts.join("<br>") : '<span class="muted">未提取到</span>';

    const timeStr = l.created_at ? new Date(l.created_at).toLocaleString("zh-CN") : "";

    html += `
      <tr>
        <td><span class="score ${scoreClass(l.score)}">${(l.score*100).toFixed(0)}分</span></td>
        <td>
          <div class="pill">${l.source || ""}</div>
          <div style="font-weight:600;">${escapeHtml(l.title || "")}</div>
          <div class="muted" style="font-size:12px; margin-top:2px;">${escapeHtml(l.url || "")}</div>
        </td>
        <td class="contact">${contactHtml}</td>
        <td style="max-width:300px;">${escapeHtml(l.snippet || "")}</td>
        <td class="muted">${timeStr}</td>
        <td class="actions">
          <button class="small" onclick="copyOutreach('${l.id}', 'lessor')">复制话术(联系出租方)</button>
          <button class="small" onclick="copyOutreach('${l.id}', 'lessee')">复制话术(联系求租方)</button>
          ${l.phone ? `<button class="small" onclick="location.href='tel:${l.phone}'">📞 拨打</button>` : ''}
          ${l.wechat ? `<button class="small" onclick="copyText('${l.wechat}')">📋 复制微信</button>` : ''}
        </td>
      </tr>
    `;
  }
  tbody.innerHTML = html;
}

async function copyOutreach(id, direction) {
  const lead = currentLeads.find(l => l.id === id);
  if (!lead) return;
  try {
    const res = await api(`/api/outreach/${id}?direction=${direction}`);
    const text = res.outreach || "";
    await navigator.clipboard.writeText(text);
    showToast("外展话术已复制到剪贴板");
  } catch (e) {
    showToast("获取话术失败：" + e);
  }
}

function copyText(text) {
  navigator.clipboard.writeText(text);
  showToast("已复制：" + text);
}

function showToast(msg) {
  const t = document.getElementById("toast");
  t.textContent = msg;
  t.style.display = "block";
  setTimeout(() => t.style.display = "none", 2500);
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":"&#39;"}[c]));
}

// 初始加载
loadLeads();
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
):
    return get_leads(days=days, min_score=min_score)

@app.get("/api/outreach/{lead_id}")
async def outreach_endpoint(lead_id: str, direction: str = Query("lessor")):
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
    text = generate_outreach(lead, "to_lessor" if direction == "lessor" else "to_lessee")
    return {"outreach": text}

if __name__ == "__main__":
    print("启动 GPU Rent Scout，访问 http://127.0.0.1:8000")
    uvicorn.run(app, host="0.0.0.0", port=8000)