# Crypto Funding Rate Low-Latency Strategy

这是一个基于 Crypto 资金费率的低延迟开单策略项目，当前可运行主入口为 `main.py`。

## 目录结构

```
zifei/
├─ main.py                    # 当前主策略入口（保留原路径，避免影响 AWS 运行）
├─ scripts/
│  └─ check_symbol.py         # 交易对检查脚本
├─ tests/
│  └─ manual/
│     ├─ test.py              # 手工测试脚本
│     └─ test_sl.py           # 止损相关测试脚本
├─ archive/
│  └─ iterations/
│     ├─ 260103.py
│     ├─ main1.py
│     ├─ V25.py
│     ├─ V28.5.py
│     └─ V34.1.py
├─ docs/
│  ├─ 复现.md
│  └─ 资费复现.docx
├─ .env.example
├─ requirements.txt
└─ .gitignore
```

## 快速开始

1. 安装依赖

```bash
pip install -r requirements.txt
```

2. 配置环境变量

```bash
cp .env.example .env
```

按实际填写：
- `BYBIT_API_KEY`
- `BYBIT_SECRET`
- `TG_BOT_TOKEN`（可选）
- `TG_CHAT_ID`（可选）

3. 运行策略

```bash
python main.py
```

## 说明

- 已将历史迭代版本与测试脚本归档，主入口不变。
- `.env` 已加入 `.gitignore`，不会被提交到 GitHub。
