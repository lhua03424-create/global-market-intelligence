# 全球市场情报系统

[English](README.md) · [离线演示](demo.py) · [测试集](tests)

一条公告在多个渠道重复出现，随后更正时间，最后又被撤回。研究者需要知道它改过几次、每次改了什么、哪些内容有来源支持。这个项目用 Python 和 SQLite 保存事件版本和证据，便于在事后还原当时能看到的信息。

## 先在本机试一次

推荐使用 Python 3.12。在仓库根目录运行以下命令。

```sh
python demo.py
```

脚本用临时数据库处理四条模拟记录，退出时清理数据。全程无需联网、配置密钥或注册外部服务。

| 输入 | 输出动作 | 保留的版本数 |
| --- | --- | ---: |
| 首次看到公告 | `inserted` | 1 |
| 重复收到相同内容 | `duplicate` | 1 |
| 公告时间被更正 | `revised` | 2 |
| 公告被撤回 | `withdrawn` | 3 |

前面三次的证据状态都是 `UNVERIFIED`。演示没有抓取真实公告，即使网址使用了官方域名，程序也不能凭网址认定消息已经核实。撤回后，旧版本仍可追溯。

## 从演示到研究

| 想完成的任务 | 从哪里入手 |
| --- | --- |
| 查看准备访问的官方日程页面 | `python -m market_intelligence calendar-refresh --plan` |
| 查看经济数据请求计划 | `python -m market_intelligence bls-data-refresh --plan` |
| 了解美联储公告如何解析 | [美联储证据解析](market_intelligence/fed_evidence.py) |
| 查找同一条事件的更正与撤回 | [事件处理](market_intelligence/realtime_events.py) |
| 理解候选筛选与可信度标记 | [候选生成](market_intelligence/candidates.py) |
| 查看报告生成逻辑 | [报告构建](market_intelligence/report_builder.py) |

前两条命令只展示计划。需要尝试真实采集时，先查看[来源配置](market_intelligence/sources.py)及对应发布方的访问规则。下面第一条命令会联网，后两条读取本地数据。

```sh
python -m market_intelligence collect --source FED
python -m market_intelligence latest --source FED --limit 5
python -m market_intelligence candidates --limit 10
```

数据默认写入 `data/`。外部站点可能限流或改版，部分数据源默认停用。若结果为空，先核对采集状态，再判断是否有新消息。

## 运行测试

在独立的 Python 环境中执行以下命令。运行完整测试需要 PDF 解析依赖，Windows 如缺少时区数据可安装 `tzdata`。

```sh
python -m pip install -r requirements-pdf.txt
python -X utf8 -m unittest discover -s tests
```

同一份代码请一次只运行一套测试，避免争用采集锁。测试会创建临时数据库，并使用本机回环服务模拟异常响应。离线通过无法证明上游接口始终可用。

## 使用边界

AI 分析和消息投递是可选模块。启用在线分析可能产生费用，并将所选证据发送给模型服务。请先查看[安全说明](SECURITY.md)。项目不连接券商执行交易，生成的研究假设需要人工核验。
