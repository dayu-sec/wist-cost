# 成本账单 → 数据面 契约 v1

> 生产方：`wist-harvest`（站点侧，采账单）
> 消费方：`wist-cost`（field 体系里的独立服务）
> 传输：平台数据面（`warp-parse`），**复用现有信封，不新增端口 / 不新增帧标记**
>
> 一句话：**账单和资产走同一条数据面，只换 `schema`；一批数据分片发，收齐且校验通过才整段替换。**
>
> 决策日期：2026-11-29。此前「成本不进数据平面 / COS 预签名」的写法作废。

## 1. 外层帧（既有格式，不新造）

数据面的 `framing = "len"` 是「ASCII 十进制长度 + 一个空格 + 正文」，而正文本身是一个带信封的记录：

```
1234 {"schema":"wist.cost.bill.v1","agent":"aliyun-prod","ts":"…","seq":7} DSNAP: {"schema":"wist.cost.bill.v1",…}
└─┬─┘ └──────────────────────────────┬──────────────────────────────────────┘ └──┬──┘ └──────────────┬──────────────┘
长度   头（JSON，字段固定 4 个）                                              帧标记      正文（本契约定义，见 §3）
```

- **长度** = 后面整条记录（头 + 帧标记 + 正文）的字节数；
- **帧标记** = ` DSNAP: `（两侧各一个空格），与资产快照**逐字一致**。不要新造 `CBILL:` 之类——数据面按 `schema` 分流已经够用，多一个标记只多一条 WPL；
- **不要**在正文末尾补 NUL：帧边界由长度前缀决定，引擎会把 NUL 收进正文，下游就解不开 JSON。

## 2. 头字段

| 字段 | 值 | 说明 |
| --- | --- | --- |
| `schema` | `wist.cost.bill.v1` | **路由键**。数据面与下游按它把成本送到对的地方；资产是 `atlas.in.inventory.v1`。 |
| `agent` | `source_code` | 与资产一致（如 `aliyun-prod`），用于按采集器过滤/排障。 |
| `ts` | `fetched_at` | **取批次自身的采集时刻，不用发送时刻**：同一批重放时帧字节必须一致，幂等才能靠比对。 |
| `seq` | 帧序号，从 1 起 | 单调递增；只用于排障与丢帧检测，不参与业务归位。 |

## 3. 正文（`frame.schema.json`）

正文 = **一个账期的一个分片**，不是整月一次性。

```json
{
  "schema": "wist.cost.bill.v1",
  "batch_id": "aliyun-prod:CHARGE:2026-10:3f9c1a",
  "range": {
    "source_code": "aliyun-prod",
    "vendor": "ALIYUN",
    "billing_account_uin": "1726085222517621",
    "cost_basis": "CHARGE",
    "period_start": "2026-10-01",
    "period_end": "2026-10-31"
  },
  "currency": "CNY",
  "period_source": "cloud_api",
  "fetched_at": "2026-11-01T03:12:45+08:00",
  "chunk": { "index": 1, "total": 3, "rows": 1200, "bytes": 348112, "sha256": "…64 hex…" },
  "total_rows": 3510,
  "lines": [ { "schema": "wist.harvest.cost.detail.v1", "…": "见 harvest-cost-v1/detail.schema.json" } ]
}
```

| 字段 | 含义 |
| --- | --- |
| `batch_id` | 一次采集的标识，同批所有分片共用。**内容不可变**。 |
| `range` | 六元组范围身份，与 `harvest-cost-v1` 的 `manifest.range` 一致。 |
| `currency` / `period_source` / `fetched_at` | 与清单同义；同批的所有分片必须相同。 |
| `chunk` | 分片元信息：序号、总数、行数、**字节数**与 **sha256**。 |
| `total_rows` | 整批行数，用于交叉校验（Σ`chunk.rows` == `total_rows`）。 |
| `lines` | 明细行数组，形状由 `harvest-cost-v1/detail.schema.json` 定义（**不在本契约重定义**）。 |

`chunk.bytes` / `chunk.sha256` 的口径：把 `lines` 按**规范 JSON** 编码后的字节数与 sha256。规范化的规则必须两侧一致：

- 每个 detail 对象用 `serde_json` 的 `Value` 序列化（键**按字母序**、紧凑无空白）；
- 每行后跟一个 `\n`，最后一行也带；UTF-8。

> 为什么强调键序：结构体默认序列化的字段顺序是**定义顺序**，而 `Value` 是排序的。
> 生产侧必须把明细先转成 `Value` 再算摘要，否则接收侧算出来的 sha256 永远对不上。

## 4. 一批怎么算「完整」

接收端**必须同时满足**下面四条，才认为这批可以入账：

1. 收齐 `chunk.total` 个分片，`index` 覆盖 `1..=total`、无重复、无缺口；
2. 每个分片的 `sha256(lines 的 NDJSON 字节)` == `chunk.sha256`，且 `chunk.bytes` 相符；
3. `chunk.rows` == `lines` 长度；Σ`chunk.rows` == `total_rows`；
4. `range` 自身合法（口径与账期一致：`CHARGE` 整月、`CONSUMPTION` 单日）。

**任一条不满足 → 整批丢弃，已发布的版本一字不动。**

不需要额外的「提交帧」：完整性由 `total` + 每片摘要表达，少一个状态机。

## 5. 重放语义

| 情况 | 行为 |
| --- | --- |
| 同 `range` + **同内容**（无论 `batch_id` 是否相同） | `unchanged`：不新版本、不动数据 |
| 同 `batch_id` + 不同内容 | **拒绝**（`batch_content_immutable`：同一批次的内容不可变；要改内容就换 `batch_id`） |
| 同 `range` + 新 `batch_id` + 不同内容 + **更新的 `fetched_at`** | **整段替换**：新版本 `published`，旧版本转 `superseded`，可回滚 |
| 同 `range` + **更旧的 `fetched_at`** + 不同内容 | **拒绝**（`stale_batch`）：数据面 rescue 可能重投旧帧，不能让它把已发布的新数字顶回去 |
| 分片收不齐（超时） | 整批丢弃并记一条；不占用内存无限等（过期时间可配，建议 1h） |

“同 range + 同内容”不看 `batch_id`，是因为**账单每天在变、也在被修正**，采集器会对同一账期
反复推：数据没变就不应该每天多存一份明细（否则一个账期一个月就多出 30 份）。
内容摘要是对**数据**算的（范围 + 币种 + 口径 + 分片 id/行数/sha256 + 总行数），
不含 `batch_id` / `fetched_at` / `request_ids`。

“同 range 换批次且内容真的变了”是补采与修正的唯一落库路径：**替换不是累加**，
所以重跑一个月不会让金额翻倍。

## 6. 约束

- **单帧大小**：≤ 数据面 `max_frame_bytes`（当前 32 MB）。生产侧按「行数」「分片字节」双阀切分
  （`wist-harvest` 默认 20000 行 / 16 MiB），宁可多分一片，不要赌一帧塞得下。
- **整批字节**：接收端必须把一批的**全部**分片收齐才能入账，所以在收字节有上限
  （`--max-pending-bytes`，默认 256 MiB）；生产侧一个范围也必须有限额
  （`wist-harvest` 的 `[cost].max_range_bytes`，默认 128 MiB），**必须小于接收端上限**。
  单批自身超限判永久失败（重投无意义），而不是永远 503。
- **接收端请求体上限要比 32 MB 大**：分片在 sink 里被包成 `content.body` 字符串，引号会被转义，
  HTTP 请求体通常比分片大 10~30%（极端情况可到 2×）。`wist-cost serve` 默认 64 MiB，
  两边要一起调。
- **顺序**：同一连接内顺序发送；接收端按 `index` 归位，**不依赖到达顺序**。
- **幂等**：同一批重放应产生**逐字节相同**的帧（`ts` 取 `fetched_at`、行序稳定），便于排障直接比对。
- **2xx 是承诺，不是礼貌**：接收端必须**先把分片落盘**（`wist-cost` 用 spool：tmp + fsync + rename）再应答；
  否则“回了 202 但进程重启”就静默丢掉一个月的账单。

## 7. 本契约不做什么

- **不新增数据面端口**：与资产共用同一条 `tcp_1`（`framing = "len"`、`ndjson`）。
- **不新增帧标记**：`DSNAP:` 沿用，按 `schema` 分流。
- **不定义明细行**：那是 `harvest-cost-v1/detail.schema.json` 的事。
- **不负责下游路由**：`wist.cost.bill.v1` 送到哪个端点属于数据面配置（站点 infra 的 sink），不在本仓。

## 8. 与 `harvest-cost-v1` 的关系

- `harvest-cost-v1` 定义的是**数据形状**：一个账期的范围身份、明细行、清单（分片列表 + 校验和）。
- 本契约定义的是**传输形态**：同一批数据在数据面上怎么分帧、怎么表达「完整」。
- 两者共用**明细行**（`detail.schema.json`）与**范围身份**（六元组），不各定义一套。

成本**不再落对象存储**（原 `COS + 预签名 PUT` 方案作废）：正文随帧到计算区，由 `wist-cost` 直接入账。

## 9. 待定

- 下游落点：站点 infra 仓需要一条 `wist.cost.bill.v1` → 计算区 cost 端点（`POST /internal/cost`）的 sink。
- 分批大小（每片多少行）——由生产侧按 32 MB 上限自适应，本契约不写死。
- 批次过期时间的默认值——先按 1h（`wist-cost serve --expire-secs`），接入时再定。
