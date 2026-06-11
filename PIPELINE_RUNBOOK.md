# 精细打标分桶链路操作手册

## 1. 节点与本地文件映射

| DataStudio 节点 / 资源 | 本地文件 | 用途 | 生产调度 |
|---|---|---|---|
| 建表 | `dataFlowMir/step2b精细打标分发.sql` 的建表段 | 建 `label_source_task`、`material_profile_label_task` 等链路表；注册 UDTF 示例也在该文件后段 | 只在初始化或表结构变更时执行 |
| 精细打标_achieved | `dataFlowMir/step2b精细打标分发.sql` | 旧版整合骨架 / 已归档参考 | 不调度 |
| claimer | `dataFlowMir/claim_source_task_node.sql` | 从 `source_file_manifest` 认领 source 文件，写 `label_source_task(status=CLAIMED)` | 手动或批次触发 |
| collector | `dataFlowMir/collector_material_profile_node.sql` | 单 `source_path_key` 回收模型结果，写 `material_profile`，推进 `PARSED` | 调试 / 单 source smoke |
| collector_auto | `dataFlowMir/collector_material_profile_auto_node.sql` | 自动扫描 `SUBMITTED` source，批量回收结果并推进 `PARSED` | 每 15 分钟调度 |
| router | `dataFlowMir/router_material_profile_node.sql` | 单 `source_path_key` 调 UDTF 写 `material_profile_routed_final`，推进 `ROUTED` | 调试 / 单 source smoke |
| router_auto | `dataFlowMir/router_material_profile_auto_node.sql` | 自动扫描 `PARSED` source，批量分桶并推进 `ROUTED` | 每 15 分钟调度 |
| route_material_udtf.py | `dataFlowMir/route_material_udtf.py` | C01-C16 分桶 UDTF 资源 | 资源更新后重新发布并注册 |
| helloworld.py | 无需本地维护 | UDTF 环境连通性测试资源 | 不调度 |
| step2_material_profile.py | `dataFlowMir/step2.py` / 旧 PyODPS 参考 | 旧版 PyODPS 参考 | 不调度 |
| step2_label_tree | `dataFlowMir/step2b精细打标分发.sql` | 旧版骨架参考 | 不调度 |
| 模型接口数据查询 | `dataFlowMir/模型接口数据查询.sql` | `new_chat_logs_v4` 查询诊断 | 手动诊断 |
| 数据分析_数据合成 | `dataFlowMir/数据分析_数据合成.sql` | 旧分析 SQL | 手动诊断 |

本地提交器目录：

```text
odps_label_submitter/
  submit_llm_task.py            # 已验证单 source / 单 job 提交器
  submit_llm_task_batched.py    # 生产批量提交器
  README.md
  PIPELINE_RUNBOOK.md
```

## 2. 表与状态

### 2.1 关键表

| 表 | 作用 | 分区 |
|---|---|---|
| `source_file_manifest` | source 文件清单；`claimer` 从这里认领 | `file_group` |
| `v2_corpus_main_v4` | 原始语料主表；本地 submitter 按 `source_path_key` 读取正文 | `source_path_key` |
| `label_source_task` | 文件级任务状态表；一行对应一个 `source_path_key` | `run_id`, `label_version` |
| `material_profile_label_task` | 行级异步模型任务台账；一行对应一个材料 task | `run_id`, `label_version` |
| `new_chat_logs_v4` | 异步 LLM 返回日志 | `ds`, `pt` |
| `material_profile` | 材料画像结果表 | `label_version`, `source_path_key` |
| `material_profile_routed_final` | 分桶结果表 | `ds`, `taxonomy` |

### 2.2 状态流

```text
CLAIMED
  -> SUBMITTING
  -> SUBMITTED
  -> PARSED
  -> ROUTED
```

失败状态：

```text
SUBMIT_FAILED
```

状态含义：

| 状态 | 含义 | 写入者 |
|---|---|---|
| `CLAIMED` | 已从 manifest 认领，等待本地提交 LLM | `claimer` |
| `SUBMITTING` | 本地 submitter 正在提交该 source 的 batch | `submit_llm_task*.py` |
| `SUBMITTED` | 该 source 的所有 batch 已提交，`material_profile_label_task` 已写完 | `submit_llm_task*.py` |
| `PARSED` | LLM 结果已回收并写入 `material_profile` | `collector` / `collector_auto` |
| `ROUTED` | 已写入 `material_profile_routed_final` | `router` / `router_auto` |
| `SUBMIT_FAILED` | 本地提交失败 | `submit_llm_task*.py` |

## 3. 初始化

### 3.1 建表

DataStudio 节点：`建表`

执行条件：

- 第一次部署链路。
- 表结构调整后。

执行项目：

```text
model_data_analysis
```

执行内容：

- `label_source_task`
- `material_profile_label_task`
- 其它生产表如已存在，不重复建。

执行后检查：

```sql
USE memos_dev;
set odps.namespace.schema=true;

DESC model_data_analysis.default.label_source_task;
DESC model_data_analysis.default.material_profile_label_task;
DESC model_data_analysis.default.material_profile;
DESC model_data_analysis.default.material_profile_routed_final;
```

### 3.2 发布 UDTF 资源

DataStudio 资源：

```text
route_material_udtf.py
```

本地文件：

```text
dataFlowMir/route_material_udtf.py
```

发布后注册函数：

```sql
USE memos_dev;
set odps.sql.python.version=cp37;

DROP FUNCTION IF EXISTS route_material_udtf;
CREATE FUNCTION route_material_udtf
AS 'route_material_udtf.RouteMaterialUDTF'
USING 'route_material_udtf.py';
```

UDTF smoke：

```sql
USE memos_dev;
set odps.sql.python.version=cp37;

SELECT
  rt.taxonomy,
  rt.support,
  rt.sub_route,
  rt.is_primary,
  rt.match_rule
FROM (
  SELECT
    '{"formal_tags":{"content_form":["代码制品"],"domain_area":["软件编程"],"structure_signal":[],"hard_information_signal":["代码接口字段"],"style_audience":[],"quality_issue":[],"risk_type":[],"code_artifact_signal":["函数签名","Python源码"],"material_primitives":["代码程序"],"verification_primitives":["语法检查"],"routing_blockers":[]},"language_profile":{"primary":"code"},"recommended_action":"use","main_value":"code","main_problem":""}' AS label_json,
    'code' AS data_family,
    'code' AS language,
    CAST(1000 AS BIGINT) AS content_length,
    CAST(0.0 AS DOUBLE) AS score,
    'Code' AS source_group,
    '' AS corpus_source,
    'smoke_resource' AS source_file
) t
LATERAL VIEW route_material_udtf(
  t.label_json,
  t.data_family,
  t.language,
  t.content_length,
  t.score,
  t.source_group,
  t.corpus_source,
  t.source_file,
  3
) rt AS taxonomy, support, sub_route, is_primary, match_rule,
        route_reason_tags_json, sample_weight, verifiability_json,
        recall_rule, recall_reason_tags_json;
```

通过标准：

```text
返回 C01 / C14 / C08 等路由结果。
```

## 4. Smoke 操作流程

目标：

```text
1 个 source
1 个 batch
5 条材料
完整跑通 claim -> submit -> collector_auto -> router_auto
```

### 4.1 参数模板

按当天日期替换：

```text
run_id = profile_smoke_YYYYMMDD_g001_001
label_version = formal_v0_6
file_group = g001
source_limit = 1
collector_ds = ryan
collector_pt = YYYYMMDD
target_ds = profile_smoke_YYYYMMDD_g001_001
```

示例：

```text
run_id = profile_smoke_20260611_g001_001
label_version = formal_v0_6
file_group = g001
source_limit = 1
collector_ds = ryan
collector_pt = 20260611
target_ds = profile_smoke_20260611_g001_001
```

### 4.2 执行 claimer

DataStudio 节点：`claimer`

参数：

```text
run_id = profile_smoke_20260611_g001_001
label_version = formal_v0_6
file_group = g001
source_limit = 1
```

执行后检查结果：

```text
status = CLAIMED
source_count = 1
row_count > 0
```

注意：

```text
claimer 使用 INSERT OVERWRITE 初始化 run 分区。
同一个 run_id + label_version 不重复执行 claimer。
```

### 4.3 本地执行批量 submitter 的 smoke 模式

命令：

```bash
cd /Users/ryanleory/proj/数据合成
export TAGGING_API_AUTH='Bearer <真实 token>'

odps_integration/.venv/bin/python odps_label_submitter/submit_llm_task_batched.py \
  --run-id profile_smoke_20260611_g001_001 \
  --label-version formal_v0_6 \
  --source-limit 1 \
  --batch-size 5 \
  --max-batches-per-source 1 \
  --allow-partial-source \
  --submit-pt 20260611
```

执行效果：

```text
读取 label_source_task 中 1 个 CLAIMED source。
读取该 source 的 row_index [0, 5)。
提交 1 个异步 job。
写 5 行 material_profile_label_task。
把 label_source_task.status 改成 SUBMITTED。
```

本地产物：

```text
data/odps_label_submitter_batched/<run_id>/<source_hash>/
  source_run_manifest.json
  batch_000000_r0_5/
    exported_materials.jsonl
    submit_payload.json
    task_meta.jsonl
    submit_response.json
    batch_manifest.json
```

提交后检查：

```sql
USE model_data_analysis;

SELECT status, COUNT(1) AS cnt
FROM label_source_task
WHERE run_id='profile_smoke_20260611_g001_001'
  AND label_version='formal_v0_6'
GROUP BY status;

SELECT ds, pt, job_id, COUNT(1) AS task_count
FROM material_profile_label_task
WHERE run_id='profile_smoke_20260611_g001_001'
  AND label_version='formal_v0_6'
GROUP BY ds, pt, job_id;
```

通过标准：

```text
label_source_task: SUBMITTED = 1
material_profile_label_task: task_count = 5
```

### 4.4 等待 LLM 日志落表

检查：

```sql
USE memos_dev;
set odps.namespace.schema=true;

WITH t AS (
  SELECT job_id, task_id
  FROM model_data_analysis.default.material_profile_label_task
  WHERE run_id='profile_smoke_20260611_g001_001'
    AND label_version='formal_v0_6'
    AND ds='ryan'
    AND pt='20260611'
),
l AS (
  SELECT job_id, task_id, MAX(http_status_code) AS http_status_code, MAX(responsebody) AS responsebody
  FROM model_data_analysis.default.new_chat_logs_v4
  WHERE ds='ryan'
    AND pt='20260611'
  GROUP BY job_id, task_id
)
SELECT
  COUNT(1) AS submitted_count,
  SUM(CASE WHEN l.task_id IS NOT NULL THEN 1 ELSE 0 END) AS returned_count,
  SUM(CASE WHEN l.responsebody IS NOT NULL THEN 1 ELSE 0 END) AS responsebody_count,
  SUM(CASE WHEN l.http_status_code='200' THEN 1 ELSE 0 END) AS http_200_count
FROM t
LEFT JOIN l
  ON t.job_id=l.job_id
 AND t.task_id=l.task_id;
```

通过标准：

```text
submitted_count = 5
returned_count = 5
responsebody_count = 5
http_200_count = 5
```

### 4.5 执行 collector_auto

DataStudio 节点：`collector_auto`

参数：

```text
run_id = profile_smoke_20260611_g001_001
label_version = formal_v0_6
collector_ds = ryan
collector_pt = 20260611
source_limit = 20
```

执行效果：

```text
扫描 status=SUBMITTED 的 source。
只处理全部 task 都有 responsebody 的 source。
写 material_profile。
把对应 source 改成 PARSED。
```

执行后检查：

```sql
USE model_data_analysis;

SELECT status, COUNT(1) AS cnt
FROM label_source_task
WHERE run_id='profile_smoke_20260611_g001_001'
  AND label_version='formal_v0_6'
GROUP BY status;

SELECT label_status, error_code, COUNT(1) AS cnt
FROM material_profile
WHERE label_version='formal_v0_6'
  AND source_path_key IN (
    SELECT source_path_key
    FROM label_source_task
    WHERE run_id='profile_smoke_20260611_g001_001'
      AND label_version='formal_v0_6'
  )
GROUP BY label_status, error_code;
```

通过标准：

```text
label_source_task: PARSED = 1
material_profile: success = 5, failed = 0
```

### 4.6 执行 router_auto

DataStudio 节点：`router_auto`

参数：

```text
run_id = profile_smoke_20260611_g001_001
label_version = formal_v0_6
target_ds = profile_smoke_20260611_g001_001
source_limit = 20
```

执行效果：

```text
扫描 status=PARSED 的 source。
调用 route_material_udtf。
写 material_profile_routed_final。
跳过已存在 material_id + taxonomy + ds。
把对应 source 改成 ROUTED。
```

执行后检查：

```sql
USE memos_dev;
set odps.namespace.schema=true;

SELECT status, COUNT(1) AS cnt
FROM model_data_analysis.default.label_source_task
WHERE run_id='profile_smoke_20260611_g001_001'
  AND label_version='formal_v0_6'
GROUP BY status;

SELECT rf.taxonomy, COUNT(1) AS cnt
FROM model_data_analysis.default.material_profile_routed_final rf
JOIN model_data_analysis.default.material_profile mp
  ON rf.material_id=mp.material_id
 AND mp.label_version='formal_v0_6'
WHERE rf.ds='profile_smoke_20260611_g001_001'
  AND mp.source_path_key IN (
    SELECT source_path_key
    FROM model_data_analysis.default.label_source_task
    WHERE run_id='profile_smoke_20260611_g001_001'
      AND label_version='formal_v0_6'
  )
GROUP BY rf.taxonomy
ORDER BY rf.taxonomy;

SELECT COUNT(1) AS duplicate_pairs
FROM (
  SELECT rf.material_id, rf.taxonomy, COUNT(1) AS cnt
  FROM model_data_analysis.default.material_profile_routed_final rf
  JOIN model_data_analysis.default.material_profile mp
    ON rf.material_id=mp.material_id
   AND mp.label_version='formal_v0_6'
  WHERE rf.ds='profile_smoke_20260611_g001_001'
    AND mp.source_path_key IN (
      SELECT source_path_key
      FROM model_data_analysis.default.label_source_task
      WHERE run_id='profile_smoke_20260611_g001_001'
        AND label_version='formal_v0_6'
    )
  GROUP BY rf.material_id, rf.taxonomy
  HAVING COUNT(1) > 1
) d;
```

通过标准：

```text
label_source_task: ROUTED = 1
material_profile_routed_final: routed rows > 0
duplicate_pairs = 0
```

## 5. 生产操作流程

### 5.1 命名

按日期和数据组命名：

```text
run_id = profile_prod_YYYYMMDD_<file_group>_<序号>
label_version = formal_v0_6
target_ds = profile_prod_YYYYMMDD_<file_group>_<序号>
collector_ds = ryan
collector_pt = YYYYMMDD
```

示例：

```text
run_id = profile_prod_20260611_g001_001
label_version = formal_v0_6
target_ds = profile_prod_20260611_g001_001
collector_ds = ryan
collector_pt = 20260611
```

### 5.2 认领 source

DataStudio 节点：`claimer`

参数：

```text
run_id = profile_prod_20260611_g001_001
label_version = formal_v0_6
file_group = g001
source_limit = 10
```

建议：

```text
首次生产 source_limit = 1
稳定后 source_limit = 10
大规模稳定后 source_limit 按队列和预算提高
```

限制：

```text
claimer 是 INSERT OVERWRITE。
一个 run 只对应一次 claimer。
同一 file_group 追加更多 source 时使用新 run_id。
多个 file_group 使用多个 run_id。
```

### 5.3 本地批量提交

生产命令：

```bash
cd /Users/ryanleory/proj/数据合成
export TAGGING_API_AUTH='Bearer <真实 token>'

odps_integration/.venv/bin/python odps_label_submitter/submit_llm_task_batched.py \
  --run-id profile_prod_20260611_g001_001 \
  --label-version formal_v0_6 \
  --source-limit 1 \
  --batch-size 512 \
  --submit-pt 20260611
```

指定 source：

```bash
odps_integration/.venv/bin/python odps_label_submitter/submit_llm_task_batched.py \
  --run-id profile_prod_20260611_g001_001 \
  --label-version formal_v0_6 \
  --source-path-key sp_xxx \
  --source-limit 1 \
  --batch-size 512 \
  --submit-pt 20260611
```

并行策略：

```text
初始阶段：单进程，source_limit=1，batch_size=512
稳定阶段：多开进程时指定不同 source_path_key
单个进程顺序提交该 source 的所有 batch
```

批量参数：

| 参数 | 生产建议 | 说明 |
|---|---:|---|
| `--source-limit` | `1` | 每次消费多少个 `CLAIMED` source |
| `--batch-size` | `512` | 每个异步 job 的材料条数 |
| `--submit-pt` | 当天 `YYYYMMDD` | collector 查询 `new_chat_logs_v4.pt` 用 |
| `--max-output-tokens` | `2600` | 单条输出上限 |
| `--reasoning-effort` | `low` | 当前默认 |
| `--sleep-seconds` | `0` 或 `0.2` | 控制提交节奏 |

禁止用于生产：

```text
--max-rows-per-source
--max-batches-per-source
--allow-partial-source
--dry-run
```

执行效果：

```text
CLAIMED -> SUBMITTING
逐 batch 提交 LLM
逐 batch 写 material_profile_label_task
全部 batch 成功后 SUBMITTING -> SUBMITTED
```

失败行为：

```text
任一 batch 提交或写台账失败：source -> SUBMIT_FAILED
错误写入 label_source_task.error_msg
```

### 5.4 collector_auto 定时

DataStudio 节点：`collector_auto`

调度周期：

```text
每 15 分钟
```

参数：

```text
run_id = profile_prod_20260611_g001_001
label_version = formal_v0_6
collector_ds = ryan
collector_pt = 20260611
source_limit = 20
```

生产建议：

```text
source_limit = 20
同一个 run 的 submitter 还在提交时，collector_auto 可以同时定时运行
collector_auto 对未落齐 responsebody 的 source 不写 material_profile
```

跨日期处理：

```text
submitter 的 --submit-pt 必须与 collector_pt 一致。
如果提交跨 0 点，按日期拆 run_id。
或为不同 pt 分别配置 collector_auto 实例。
```

### 5.5 router_auto 定时

DataStudio 节点：`router_auto`

调度周期：

```text
每 15 分钟
```

参数：

```text
run_id = profile_prod_20260611_g001_001
label_version = formal_v0_6
target_ds = profile_prod_20260611_g001_001
source_limit = 20
```

生产建议：

```text
router_auto 可以与 collector_auto 同周期运行。
router_auto 只处理 PARSED source。
router_auto 对 material_id + taxonomy + ds 做去重跳过。
```

### 5.6 生产完成验收

总状态：

```sql
USE model_data_analysis;

SELECT status, COUNT(1) AS source_count, SUM(row_count) AS raw_row_count
FROM label_source_task
WHERE run_id='profile_prod_20260611_g001_001'
  AND label_version='formal_v0_6'
GROUP BY status
ORDER BY status;
```

行级任务数：

```sql
SELECT COUNT(1) AS task_count
FROM material_profile_label_task
WHERE run_id='profile_prod_20260611_g001_001'
  AND label_version='formal_v0_6';
```

画像结果：

```sql
SELECT label_status, error_code, COUNT(1) AS cnt
FROM material_profile
WHERE label_version='formal_v0_6'
  AND source_path_key IN (
    SELECT source_path_key
    FROM label_source_task
    WHERE run_id='profile_prod_20260611_g001_001'
      AND label_version='formal_v0_6'
  )
GROUP BY label_status, error_code
ORDER BY label_status, error_code;
```

路由结果：

```sql
USE memos_dev;
set odps.namespace.schema=true;

SELECT rf.taxonomy, COUNT(1) AS cnt
FROM model_data_analysis.default.material_profile_routed_final rf
JOIN model_data_analysis.default.material_profile mp
  ON rf.material_id=mp.material_id
 AND mp.label_version='formal_v0_6'
WHERE rf.ds='profile_prod_20260611_g001_001'
  AND mp.source_path_key IN (
    SELECT source_path_key
    FROM model_data_analysis.default.label_source_task
    WHERE run_id='profile_prod_20260611_g001_001'
      AND label_version='formal_v0_6'
  )
GROUP BY rf.taxonomy
ORDER BY rf.taxonomy;
```

重复检查：

```sql
SELECT COUNT(1) AS duplicate_pairs
FROM (
  SELECT rf.material_id, rf.taxonomy, COUNT(1) AS cnt
  FROM model_data_analysis.default.material_profile_routed_final rf
  JOIN model_data_analysis.default.material_profile mp
    ON rf.material_id=mp.material_id
   AND mp.label_version='formal_v0_6'
  WHERE rf.ds='profile_prod_20260611_g001_001'
    AND mp.source_path_key IN (
      SELECT source_path_key
      FROM model_data_analysis.default.label_source_task
      WHERE run_id='profile_prod_20260611_g001_001'
        AND label_version='formal_v0_6'
    )
  GROUP BY rf.material_id, rf.taxonomy
  HAVING COUNT(1) > 1
) d;
```

通过标准：

```text
label_source_task: 全部 ROUTED，或少量 SUBMIT_FAILED 有明确 error_msg
material_profile: success 占主要比例；failed 有 error_code
material_profile_routed_final: 每个成功 material 至少有 1 条 route
duplicate_pairs = 0
```

## 6. 常见操作

### 6.1 查看 run 状态

```sql
USE model_data_analysis;

SELECT status, COUNT(1) AS source_count, SUM(row_count) AS raw_row_count
FROM label_source_task
WHERE run_id='<run_id>'
  AND label_version='<label_version>'
GROUP BY status
ORDER BY status;
```

### 6.2 查看某个 source 状态

```sql
USE model_data_analysis;

SELECT *
FROM label_source_task
WHERE run_id='<run_id>'
  AND label_version='<label_version>'
  AND source_path_key='<source_path_key>';
```

### 6.3 查看 LLM 返回是否落齐

```sql
USE memos_dev;
set odps.namespace.schema=true;

WITH t AS (
  SELECT job_id, task_id
  FROM model_data_analysis.default.material_profile_label_task
  WHERE run_id='<run_id>'
    AND label_version='<label_version>'
    AND source_path_key='<source_path_key>'
    AND ds='<collector_ds>'
    AND pt='<collector_pt>'
),
l AS (
  SELECT job_id, task_id, MAX(responsebody) AS responsebody, MAX(http_status_code) AS http_status_code
  FROM model_data_analysis.default.new_chat_logs_v4
  WHERE ds='<collector_ds>'
    AND pt='<collector_pt>'
  GROUP BY job_id, task_id
)
SELECT
  COUNT(1) AS submitted_count,
  SUM(CASE WHEN l.task_id IS NOT NULL THEN 1 ELSE 0 END) AS returned_count,
  SUM(CASE WHEN l.responsebody IS NOT NULL THEN 1 ELSE 0 END) AS responsebody_count,
  SUM(CASE WHEN l.http_status_code='200' THEN 1 ELSE 0 END) AS http_200_count
FROM t
LEFT JOIN l
  ON t.job_id=l.job_id
 AND t.task_id=l.task_id;
```

### 6.4 查看解析失败样本

```sql
USE model_data_analysis;

SELECT
  source_path_key,
  row_index,
  material_id,
  error_code,
  SUBSTR(error_msg, 1, 500) AS error_msg_head
FROM material_profile
WHERE label_version='<label_version>'
  AND source_path_key='<source_path_key>'
  AND label_status='failed'
LIMIT 20;
```

### 6.5 查看路由结果明细

```sql
USE memos_dev;
set odps.namespace.schema=true;

SELECT
  mp.row_index,
  rf.material_id,
  rf.taxonomy
FROM model_data_analysis.default.material_profile_routed_final rf
JOIN model_data_analysis.default.material_profile mp
  ON rf.material_id=mp.material_id
 AND mp.label_version='<label_version>'
 AND mp.source_path_key='<source_path_key>'
WHERE rf.ds='<target_ds>'
ORDER BY mp.row_index, rf.taxonomy
LIMIT 100;
```

## 7. 失败处理

### 7.1 claimer 重跑

`claimer` 使用 `INSERT OVERWRITE`。

处理规则：

```text
run 下游尚未开始：可以重跑。
run 已进入 SUBMITTING / SUBMITTED / PARSED / ROUTED：不重跑。
需要追加 source：新建 run_id。
```

### 7.2 submitter 失败

状态：

```text
SUBMIT_FAILED
```

查看：

```sql
SELECT source_path_key, error_msg
FROM label_source_task
WHERE run_id='<run_id>'
  AND label_version='<label_version>'
  AND status='SUBMIT_FAILED';
```

处理：

```text
小规模 smoke：新建 run_id 重跑。
生产：定位失败 source；确认 material_profile_label_task 是否已有部分任务行；清理策略单独审批。
```

### 7.3 collector 未推进

常见原因：

```text
new_chat_logs_v4 还未落齐。
collector_ds / collector_pt 与 submitter 写入的 ds / pt 不一致。
responsebody 路径变化导致解析失败。
```

检查：

```sql
SELECT ds, pt, COUNT(1)
FROM material_profile_label_task
WHERE run_id='<run_id>'
  AND label_version='<label_version>'
GROUP BY ds, pt;
```

处理：

```text
ds/pt 不一致：用正确 collector_ds / collector_pt 重跑 collector_auto。
日志未落齐：等待下一轮 15min 调度。
解析失败：查看 material_profile.error_code / error_msg。
```

### 7.4 router 未推进

常见原因：

```text
source 仍是 SUBMITTED，collector 未完成。
material_profile 没有 success 行。
route_material_udtf 资源未发布或函数未注册。
```

检查：

```sql
SELECT status, COUNT(1)
FROM label_source_task
WHERE run_id='<run_id>'
  AND label_version='<label_version>'
GROUP BY status;
```

处理：

```text
先保证 source 到 PARSED。
确认 route_material_udtf smoke 通过。
重跑 router_auto。
```

## 8. 调度建议

### 8.1 最小生产调度

```text
claimer：手动触发，每个 run 执行一次。
submitter：本地手动或外部 worker，按 run_id/label_version 消费 CLAIMED。
collector_auto：DataStudio 每 15 分钟。
router_auto：DataStudio 每 15 分钟。
```

### 8.2 调度参数固定方式

collector_auto：

```text
run_id = profile_prod_20260611_g001_001
label_version = formal_v0_6
collector_ds = ryan
collector_pt = 20260611
source_limit = 20
```

router_auto：

```text
run_id = profile_prod_20260611_g001_001
label_version = formal_v0_6
target_ds = profile_prod_20260611_g001_001
source_limit = 20
```

### 8.3 批次结束条件

```text
label_source_task 中该 run 全部 source 状态为 ROUTED 或 SUBMIT_FAILED。
material_profile_label_task 行数等于本次实际提交材料数。
material_profile success + failed 行数等于 material_profile_label_task 行数。
material_profile_routed_final duplicate_pairs = 0。
```

## 9. 已验证的端到端 smoke 结果

验证批次：

```text
run_id = profile_prod_smoke_20260610_g001_001
label_version = formal_v0_6
source_path_key = sp_15cab79ba689e335a0585f8c55e8dcad
target_ds = profile_prod_smoke_20260610_g001_001
```

结果：

```text
label_source_task.status = ROUTED
material_profile success = 5
material_profile failed = 0
material_profile_routed_final rows = 15
duplicate_pairs = 0
```

路由分布：

```text
C03: 1
C04: 1
C05: 1
C08: 2
C09: 1
C10: 1
C11: 2
C12: 1
C13: 1
C15: 1
C16: 3
```

