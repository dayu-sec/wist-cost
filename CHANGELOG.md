# Changelog

## 0.3.0-alpha — 2026-11-29

**支持阿里云：成本范围多了 `ALIYUN`；并且有了数据面写入端点。**

### 新增

- `Vendor::ALIYUN`（`range.vendor` 接受 `ALIYUN`，契约 `harvest-cost-v1` 的
  `manifest.schema.json` 枚举同步放开）。`billing_account_uin` 对阿里云取 AccountId。
  范围身份仍是不含客户的六元组，客户归属继续由 `billing_account_uin` 映射。
- **`wist-cost serve`：数据面写入端点**（成本走数据平面，路径 B）。
  - `POST /internal/cost`，报文与 atlas 写口同形：`{cust_id, content}`，
    `content.body` 是 `wist.cost.bill.v1` 分片 JSON 的**原文**。
  - 按 `batch_id` 攒 `chunk.total` 个分片，收齐且 sha256 / 行数 / `total_rows` /
    `range` 四条全过才整段替换；不齐就暂存（`--expire-secs`，默认 1h）。
  - `cust_id`（网关 `tenant_id`）只用于排障/审计，**不进范围身份**。
  - `GET /internal/cost/stats`、`GET /healthz`。
- **客户号落库（迁移 `0003`）**：`cost_range_version.tenant_id` 与 `cost_detail.tenant_id`。
  - 客户号 = 网关绑定的 `tenant_id`，随数据面投递上来；**不进范围身份**（六元组仍是幂等键）。
  - 明细上冗余一份：按客户查明细免 join。
  - **串户保护**：同一范围已属于客户 A 时，客户 B 的投递被拒（`range_tenant_conflict`），
    不会静默覆盖。
  - 文件入账（`ingest --manifest`）没有网关，落 `unknown`；可显式给 `--tenant`。
- **去重看内容、不看 `batch_id`**：同一范围 + 同一内容摘要（仍是有效版本）直接 `unchanged`。
  账单每天在变、也在被修正，采集器会对同一账期反复推；按 `batch_id` 判重会让库里
  一个账期一个月多出 30 份明细。内容摘要只覆盖数据（范围/币种/口径/分片 id+行数+sha256/总行数），
  **不含** `batch_id` / `fetched_at` / `request_ids`。`unchanged` 时报告里的 `batch_id`
  是库里实际生效的那一批。
- **入账顺序保护**：同一范围只允许“更新”覆盖“更旧”。
  - 同 `batch_id` 改内容 → `batch_content_immutable`；
  - `fetched_at` 不比已发布版本新 → `stale_batch`。
  数据面 `drop_when_error=false` 会 rescue 重投失败帧，一个迟到的旧批次不能把新数字顶回去。
- **在收字节上限的一致**：单批**自身**超过 `--max-pending-bytes` 判**永久失败**（400）
  并给出可行的修改项；只有“上限被其它批次占着”才是 503（那些会过期）。
  生产端用 `[cost].max_range_bytes`（默认 128 MiB）在抓取期就拦住，保证一批总能放进 256 MiB。
- 发布产物：`docker/Dockerfile`（distroless `cc-debian13`，多架构）+
  `.github/workflows/{build-and-test,release}.yml`（ghcr + 腾讯云 TCR）。

### 取舍

- **单写入者变成硬约束**：启动时对 `<spool>/.lock` 加独占文件锁，抢不到就拒绝启动（写 pid 进锁文件）。
  两个实例共用一个 spool 会脑裂（各拿一半分片、互删目录），但不会报错——只能靠锁拦住。
  部署上 `replicas` 必须为 1，spool 不得跨机共享。
- **已应答即落盘（spool）**：每片先写 `--spool-dir`（tmp + fsync + rename + 刷父目录）再回 2xx；
  重启后从中恢复半批，并由定时任务自动补入账。否则“回了 202 但进程重启”就会
  静默丢一个月的账单。spool 过期与内存同步清理，不会只涨不消。
- **上限都是启动期校验**：`--expire-secs` / `--body-limit-bytes` / `--max-pending-bytes`
  设 0 直接拒绝启动（0 分别等于“永不过期”“拒收一切”“拒收一切”）。
- **删除 `watch`（扫目录）**：成本改走数据面后，本地目录不再是输入；只留一条入口，
  避免两套路径。`ingest --manifest` 保留，用于排障与回放。
- 分片摘要按**规范 JSON**（键排序、紧凑、每行带 `\n`）计，两侧必须同一套序列化，
  否则摘要对不上；细节见契约 README。

### 不变

- 对象键布局、范围替换语义、金额口径与 PG schema 均未变；升级不需要改库。
- 仍只读明文 `.ndjson`（与 harvest 当前产物一致；zstd 是 W1 两侧同时改）。

## 0.2.0 — 2026-11-13

**成本不再带客户：范围身份从七元组降到六元组。**

harvest 0.2.0 起采集器不认识客户（一个网关只服务一个客户，身份由数据通道打标），成本产物
也就没有 `tenant`。客户归属下沉到本服务：用 `billing_account_uin` 映射客户清单
（与资产侧同一份「云账号 ⊂ 客户」关系）。

### 不兼容

- 契约 `harvest-cost-v1`：`range` 去掉 `tenant`（不再必填）；`additionalProperties: false`
  下**旧 manifest 里的 `tenant` 会被拒** —— 必须与 `wist-harvest 0.2.0` 一起升。
- 对象键：`cost/{tenant}/{vendor}/…` → `cost/{vendor}/…`；
  `WIST_COST_OBJECT_KEY_TEMPLATE` 的 `{tenant}` 占位符删掉（配了也不会生效）。
- PG：`cost_range` 删掉 `tenant` 列，唯一键改为六元组。W0 未发布过，重建库即可
  （`wist-cost migrate` 到新库）。
- `ingest --dry-run` 输出的 `range` 少一段。

## 0.1.0 — 2026-11-12

W0 骨架：契约驱动的成本入账跑通。

- workspace 拆三层：`cost-core`（领域）/ `cost-store`（PG + 对象存储）/ `cost-app`（bin `wist-cost`）。
- PG schema（sqlx 迁移）：`cost_range`（七元组唯一）、`cost_range_version`
  （`staging → published → superseded`，`published` 上有部分唯一索引）、`cost_detail`
  （按 `bill_month` 分区，`shard_id + row_no` 指向原文）、`cost_match` /
  `cost_daily_summary`（只建表，W1 实现）。
- 金额：自研十进制 `Money`（`i128 + scale`），列一律 `numeric(30,12)`，无浮点；
  `null`（未知）、`"0"`（确认零）、负数退款三态保留；有效小数位 > 12 直接拒绝而不是静默舍入。
- 范围替换幂等：staging 写入 → 行数/金额对账 → 原子切换有效版本；旧版本保留可回滚。
  同 `batch_id` + 同内容摘要的重放返回 `unchanged`，不加版本。
- 契约校验：`shards[].sha256`、分片行数、`total_rows`、`cost_date` 落在范围内、
  `resource_key` 推导、组件金额与汇总一致；不符整批拒绝、不产生有效版本。
- 对象存储：`objects.kind = local`（读本地分片，对象键按设计 §4 布局）；
  `s3` 只有配置位与 trait 占位。
- CLI：`migrate` / `ingest`（含 `--dry-run`）/ `healthz`（回显 `objects.kind`、
  schema 版本、范围与明细量）。
- 测试：47 个逻辑层用例 + 9 个 PG 入账用例（直接读 `contracts/harvest-cost-v1/fixtures/`）。
