"""
Compute Scout Agent - 算力租赁商机获取智能体（原型版）
功能：从公开渠道抓取与算力需求相关的线索，自动评分、入库、生成外展草稿。
"""

import os
import re
import sqlite3
import hashlib
import feedparser
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional, Dict
from abc import ABC, abstractmethod


# ====================== 配置 ======================
@dataclass
class AgentConfig:
    keywords: List[str] = None
    rss_feeds: List[str] = None
    score_weights: Dict[str, float] = None
    db_path: str = "compute_leads.db"
    min_score: float = 0.30  # 低于此分数的线索直接丢弃

    def __post_init__(self):
        if self.keywords is None:
            self.keywords = [
                # 中文
                "算力租赁", "GPU租赁", "显卡租赁", "H100", "A100", "L40S",
                "大模型训练", "AI训练集群", "云GPU", "算力云", "模型微调",
                "LLM训练", "推理集群", "GPU服务器", "AI基础设施",
                # 英文
                "GPU rental", "GPU cloud", "compute rental", "H100 cluster",
                "A100 cluster", "AI training cluster", "large model training"
            ]
        if self.rss_feeds is None:
            # 示例源，请替换为你行业内的真实 RSS（钛媒体、36氪、HackerNews、AI媒体等）
            self.rss_feeds = [
                "https://news.ycombinator.com/rss",
            ]
        if self.score_weights is None:
            self.score_weights = {
                "keyword_match": 0.4,
                "company_signal": 0.2,
                "urgency": 0.2,
                "recency": 0.2,
            }


# ====================== 数据模型 ======================
@dataclass
class Lead:
    id: str
    title: str
    company: str
    source: str
    url: str
    content: str
    score: float
    status: str = "new"          # new / contacted / qualified / lost
    created_at: str = field(default_factory=lambda: datetime.now().isoformat())
    outreach_draft: str = ""


# ====================== 记忆层（轻量 CRM）======================
class LeadMemory:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        c = conn.cursor()
        c.execute("""
            CREATE TABLE IF NOT EXISTS leads (
                id TEXT PRIMARY KEY,
                title TEXT,
                company TEXT,
                source TEXT,
                url TEXT,
                content TEXT,
                score REAL,
                status TEXT,
                created_at TEXT,
                outreach_draft TEXT
            )
        """)
        conn.commit()
        conn.close()

    def exists(self, lead_id: str) -> bool:
        conn = sqlite3.connect(self.db_path)
        c = conn.cursor()
        c.execute("SELECT 1 FROM leads WHERE id=?", (lead_id,))
        r = c.fetchone()
        conn.close()
        return r is not None

    def save(self, lead: Lead):
        conn = sqlite3.connect(self.db_path)
        c = conn.cursor()
        c.execute("""
            INSERT OR REPLACE INTO leads
            (id,title,company,source,url,content,score,status,created_at,outreach_draft)
            VALUES (?,?,?,?,?,?,?,?,?,?)
        """, (lead.id, lead.title, lead.company, lead.source, lead.url, lead.content,
              lead.score, lead.status, lead.created_at, lead.outreach_draft))
        conn.commit()
        conn.close()

    def get_new_leads(self, limit: int = 50) -> List[Lead]:
        conn = sqlite3.connect(self.db_path)
        c = conn.cursor()
        c.execute("""
            SELECT id,title,company,source,url,content,score,status,created_at,outreach_draft
            FROM leads WHERE status='new' ORDER BY score DESC LIMIT ?
        """, (limit,))
        rows = c.fetchall()
        conn.close()
        return [Lead(*r) for r in rows]


# ====================== 数据源连接器 ======================
class Connector(ABC):
    @abstractmethod
    def fetch(self) -> List[Dict]:
        pass


class RSSConnector(Connector):
    def __init__(self, feeds: List[str]):
        self.feeds = feeds

    def fetch(self) -> List[Dict]:
        items = []
        for url in self.feeds:
            try:
                d = feedparser.parse(url)
                for e in d.entries[:20]:
                    items.append({
                        "title": getattr(e, "title", ""),
                        "url": getattr(e, "link", ""),
                        "content": getattr(e, "summary", ""),
                        "source": url,
                        "published": getattr(e, "published", ""),
                    })
            except Exception as ex:
                print(f"[RSS] 解析失败 {url}: {ex}")
        return items


# ====================== 评分引擎 ======================
class Scorer:
    def __init__(self, config: AgentConfig):
        self.config = config

    def score(self, item: Dict) -> float:
        text = (item["title"] + " " + item["content"]).lower()

        # 关键词命中率（最多 3 个关键词算满分）
        kw_hits = sum(1 for k in self.config.keywords if k.lower() in text)
        kw_score = min(kw_hits / 3.0, 1.0)

        # 企业信号：出现公司/科技/集团/Inc/Corp 等词
        company_score = 0.8 if any(w in text for w in [
            "有限公司", "科技", "集团", "inc", "corp", "company", "技术", "人工智能"
        ]) else 0.4

        # 紧迫度：招聘、融资、紧急、立即等
        urgency_score = 0.9 if any(w in text for w in [
            "紧急", "招聘", "立即", "budget", "pre-seed", "series a", "融资", "hiring"
        ]) else 0.5

        # 新鲜度（简化，实际可解析 published 时间）
        recency_score = 0.8

        w = self.config.score_weights
        return round(
            kw_score * w["keyword_match"] +
            company_score * w["company_signal"] +
            urgency_score * w["urgency"] +
            recency_score * w["recency"],
            2
        )


# ====================== 外展文案生成 ======================
class OutreachWriter:
    def __init__(self, config: AgentConfig):
        self.config = config

    def write(self, lead: Lead) -> str:
        # 若有 OpenAI Key，此处可替换为 LLM 生成更个性化的文案
        return f"""主题：关于 {lead.company} 的弹性算力资源协作建议

您好，

我注意到 {lead.company} 近期与算力/GPU 集群相关（来源：{lead.source}）。

我们提供弹性算力租赁服务，支持 H100、A100、L40S 等 GPU 资源，按小时/按月计费，可快速交付集群，适合大模型训练、推理部署及科研场景。

贵司当前的算力架构是否有扩容或降本需求？可否安排一次简短的技术对接？

期待您的回复。

祝商祺
[你的姓名]
[公司名称]
[联系方式]
""".strip()


# ====================== 智能体主流程 ======================
class ComputeScoutAgent:
    def __init__(self, config: Optional[AgentConfig] = None):
        self.config = config or AgentConfig()
        self.memory = LeadMemory(self.config.db_path)
        self.connectors: List[Connector] = [RSSConnector(self.config.rss_feeds)]
        self.scorer = Scorer(self.config)
        self.writer = OutreachWriter(self.config)

    def run(self):
        print("=== 算力租赁商机智能体启动 ===")
        all_items = []
        for conn in self.connectors:
            items = conn.fetch()
            print(f"[Connector] {conn.__class__.__name__} 抓取 {len(items)} 条")
            all_items.extend(items)

        new_leads = 0
        for item in all_items:
            lead_id = hashlib.md5((item["url"] or item["title"]).encode()).hexdigest()
            if self.memory.exists(lead_id):
                continue

            score = self.scorer.score(item)
            if score < self.config.min_score:
                continue

            company = self._extract_company(item["title"], item["content"])

            lead = Lead(
                id=lead_id,
                title=item["title"],
                company=company,
                source=item["source"],
                url=item["url"],
                content=item["content"][:500],
                score=score,
                outreach_draft=self.writer.write(Lead(id="", title="", company="", source="", url="", content="", score=0)),
            )
            # 重新生成含真实信息的草稿
            lead.outreach_draft = self.writer.write(lead)
            self.memory.save(lead)
            new_leads += 1
            print(f"[新线索] score={score} | {company} | {item['title'][:60]}")

        print(f"=== 本轮新增 {new_leads} 条商机线索 ===")
        return self.memory.get_new_leads()

    def _extract_company(self, title: str, content: str) -> str:
        text = title + " " + content
        m = re.search(r"([\u4e00-\u9fa5A-Za-z0-9]{2,30}(?:有限公司|科技|集团|Inc|Corp|Company|技术|人工智能))", text)
        return m.group(1) if m else "未知公司"

    def show_top_leads(self, n: int = 10):
        leads = self.memory.get_new_leads(n)
        print("\n=== 高分商机线索 ===")
        for i, l in enumerate(leads, 1):
            print(f"{i}. [{l.score}] {l.company} - {l.title[:50]}")
            print(f"   来源: {l.source} | {l.url}")
            print(f"   外展预览: {l.outreach_draft.splitlines()[0] if l.outreach_draft else '无'}")
            print()


if __name__ == "__main__":
    agent = ComputeScoutAgent()
    agent.run()
    agent.show_top_leads()