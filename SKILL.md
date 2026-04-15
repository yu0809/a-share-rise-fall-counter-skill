---
name: a-share-rise-fall-counter
description: 当用户需要统计当前时间点相对近一年、近三个月、近一个月 A 股上涨、下跌和平盘家数时使用。该 skill 只比较起点与终点价格，不分析中间过程；默认按当前最新价对比对应锚点日前最近交易日的历史收盘价，并通过缓存、限速、随机抖动、重试和 Eastmoney/Tencent 回退降低反爬与限流风险。
---

# A Share Rise Fall Counter

## Overview

这个 skill 用来回答这类问题：

- 现在 A 股近一年上涨和下跌的家数分别是多少
- 现在 A 股近三个月、近一个月上涨下跌各有多少
- 按当前点位对比 1 年前 / 3 个月前 / 1 个月前，只看起点和终点，不看路径

默认口径：

- 市场范围：沪深京 A 股；如果用户明确不要北交所，给脚本加 `--exclude-bj`
- 终点价格：当前快照里的 `最新价`
- 起点价格：锚点日期当天或之前最近一个交易日的 `收盘价`
- 复权方式：默认 `qfq`，避免分红送转把涨跌方向扭曲
- 历史数据源：默认 `tencent`，优先稳定性；如果用户要先试 Eastmoney 再回退，可显式传 `--provider auto`
- 结果分类：`上涨` / `下跌` / `平盘` / `排除`

## Workflow

1. 直接运行主脚本：

```bash
python3 /Users/jaysonyu/Desktop/stock_skill/a-share-rise-fall-counter/scripts/count_a_share_moves.py --format markdown
```

2. 如果用户明确要求不含北交所：

```bash
python3 /Users/jaysonyu/Desktop/stock_skill/a-share-rise-fall-counter/scripts/count_a_share_moves.py --exclude-bj --format markdown
```

3. 如果用户明确要求“不复权”口径：

```bash
python3 /Users/jaysonyu/Desktop/stock_skill/a-share-rise-fall-counter/scripts/count_a_share_moves.py --adjust none --format markdown
```

4. 如果只是想先做小样本冒烟测试，先限制股票数：

```bash
python3 /Users/jaysonyu/Desktop/stock_skill/a-share-rise-fall-counter/scripts/count_a_share_moves.py --max-symbols 100 --format markdown
```

## Anti-Crawl Rules

默认不要手动把并发和频率开大。这个 skill 已经把反爬控制放进脚本里：

- 历史数据默认低并发
- 每次请求之间带全局最小间隔
- 失败自动指数退避重试
- 请求节奏带随机抖动
- 默认禁用 `requests` 继承环境代理，避免本地代理把行情请求打断
- 实时快照优先走 Eastmoney，失败后自动回退 Sina
- 历史数据默认走 Tencent；如果显式用 `--provider auto`，会先试 Eastmoney 再回退 Tencent
- 历史数据和实时快照都做本地缓存，重复查询优先复用缓存

除非用户明确要求加速，否则优先保持默认参数。需要调优时，先小幅调整：

- `--workers`
- `--min-request-interval`
- `--retries`

不要一上来把并发拉高到十几二十个，这会明显增加被限流的概率。

## Output Contract

默认输出 Markdown 表格，包含：

- 统计时点
- 市场范围
- 复权口径
- 1 年 / 3 个月 / 1 个月三档的上涨、下跌、平盘、排除家数
- 每档覆盖率

如果需要给程序继续消费，用：

```bash
python3 /Users/jaysonyu/Desktop/stock_skill/a-share-rise-fall-counter/scripts/count_a_share_moves.py --format json
```

## When To Read References

只有在以下情况再读参考文件：

- 用户追问“为什么默认前复权”
- 用户追问“排除家数是怎么定义的”
- 需要调整限流、缓存或回退策略

对应参考文件：

- `references/methodology.md`
