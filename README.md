# Thomas 的个人 AI 档案

基于 GitHub Pages 的个人 AI 档案 / 作品集，展示人工智能、自动化与数据工程相关项目。

## 在线预览

👉 https://<你的 GitHub 用户名>.github.io/<仓库名>/

## 项目结构

```
ai-portfolio/           # 或直接放在仓库根目录
├── index.html          # 主页面
├── css/
│   └── style.css       # 样式表
├── js/
│   └── main.js         # 交互脚本
├── assets/             # 图片、GIF 等资源
│   ├── profile.png     # 个人头像（如无则自动回退到 preview_grid.png）
│   ├── *.png
│   └── *.gif
├── compute_scout_agent.py      # 算力资源探测 Agent
├── gpu_rent_scraper.py         # GPU 租赁价格爬虫
├── gpu_rent_scraper_enhanced.py # 增强版爬虫
├── make_sticker.py             # 微信表情包生成器
└── README.md
```

## 本地预览

这是一个纯静态页面，无需构建工具：

```bash
# 进入目录
cd ai-portfolio

# 使用 Python 启动本地服务器（任选其一）
python -m http.server 8000

# 然后在浏览器打开
open http://localhost:8000
```

或直接用浏览器打开 `index.html` 即可（部分交互在 file:// 协议下受限，建议用本地服务器）。

## 部署到 GitHub Pages

### 方案 A：作为用户/组织主页（推荐，访问 https://<用户名>.github.io/）

1. 在 GitHub 创建新仓库名为 `<你的用户名>.github.io`（公开仓库）
2. 将本目录下所有文件推送到该仓库的 `main` 分支
3. 几分钟后访问 `https://<你的用户名>.github.io/` 即可看到你的个人档案

### 方案 B：作为普通项目仓库（访问 https://<用户名>.github.io/<仓库名>/）

1. 在 GitHub 创建新仓库，例如 `ai-portfolio`
2. 将文件推送到该仓库的 `main` 分支
3. 进入仓库 **Settings → Pages**，将 Source 设置为 `Deploy from a branch`，分支选 `main`，文件夹选 `/ (root)`
4. 保存后访问 `https://<你的用户名>.github.io/ai-portfolio/`

## 自定义建议

- 将 `assets/profile.png` 替换为你的个人头像
- 修改 `index.html` 中的 GitHub 链接（搜索 `github.com/thomas` 替换为你的用户名）
- 根据自己的实际项目增减 `#projects` 区域的项目卡片
- 修改 `css/style.css` 中的 `--accent` 颜色更换主题色

## 开源协议

MIT License