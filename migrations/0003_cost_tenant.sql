-- 客户标识落库。
--
-- 为什么不在「范围身份」里：范围是**哪个账号的哪个月**（六元组），跟客户无关；
-- 客户是**谁的数据**，由网关在数据面绑定 `tenant_id`，随投递一起上来。
-- 所以两件事分开：身份管幂等/替换，`tenant_id` 管归属与多客户隔离查询。
--
-- 版本上记一次（一次发布来自一个网关），明细上冗余一份（按客户查明细不用回表 join，
-- 且映射关系以后变了也不影响已入账数据的归属）。
--
-- 默认 `'unknown'`：从文件入账（`ingest --manifest`，排障/回放）没有网关，也就没有客户。
-- 服务入口（`POST /internal/cost`）必须带 `cust_id`，写的是真实客户号。

alter table cost_range_version
  add column if not exists tenant_id text not null default 'unknown';

alter table cost_detail
  add column if not exists tenant_id text not null default 'unknown';

comment on column cost_range_version.tenant_id is
  '客户号（网关绑定的 tenant_id）。不属于范围身份：同一范围重发仍是替换。';
comment on column cost_detail.tenant_id is
  '客户号的冗余列：按客户查明细免 join；归属以入账时的网关打标为准。';

create index if not exists cost_range_version_tenant_idx
  on cost_range_version (tenant_id);

create index if not exists cost_detail_tenant_month_idx
  on cost_detail (tenant_id, bill_month);
