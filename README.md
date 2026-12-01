# 备份镜像分段写锁演练 + SHA-256 核验封存

两台代理按**左闭右开字节区间** `[start, end)` 对同一份备份镜像分段写入的单文件演练。
Flask 提供 API 与网页,SQLite 持久化文件字节与锁表,重点演示:

- 分段写锁与文件服务重启时的锁语义(30 秒暂留、换领、栅栏锁号);
- **备份传完后,值班员用源端给出的 SHA-256「核验并封存」整份镜像**:
  按偏移顺序扫描原始字节,扫描期间代理仍可写入;只有封存时刻摘要与预期一致、
  且本轮未被清空/改写打断,镜像才转为只读;
- 封存后拒绝领锁、换领、写入,服务重启(新进程打开同一 SQLite)仍保持只读;
- 「清空重来」轮次 +1,旧核验请求即使面对完全相同的字节也不能封存新一轮。

## 文件清单

| 文件 | 说明 |
|---|---|
| `app.py` | 单文件 Flask 应用:API + 网页 + SQLite 持久化 + 启动恢复 + 核验封存 |
| `requirements.txt` | 依赖(仅 Flask) |
| `Dockerfile` / `docker-compose.yml` | 容器化启动,SQLite 挂卷持久化 |
| `test_flow.py` | 原有端到端演练脚本(25 项断言:锁/暂留/换领/逾期) |
| `test_seal.py` | **新增**核验封存自测(46 项断言,可自启临时服务与新进程) |

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

本地直跑(无 Docker 时):

```bash
pip install -r requirements.txt
python3 app.py        # http://localhost:8000
```

环境变量:

| 变量 | 默认 | 说明 |
|---|---|---|
| `PORT` | `8000` | 监听端口 |
| `FILE_SIZE` | `256` | 镜像字节数,仅首次建库生效 |
| `GRACE_SECONDS` | `30` | 重启后区间暂留秒数 |
| `DB_PATH` | `data/demo.db`(容器内 `/data/demo.db`) | SQLite 路径 |
| `VERIFY_STEP_DELAY_MS` | `0` | 核验扫描时每 32 字节的停顿毫秒;演练并发时可设 `100`~`120` |

> `docker-compose.yml` 已把 `VERIFY_STEP_DELAY_MS` 设为 `100`,把 256B 镜像的
> 扫描窗口拉到约 0.8s,便于在网页上观察「扫描中仍可写入」。设为 `0` 即瞬时扫描。

## 网页操作

顶部:服务器时钟、封存徽标(`可写 · 未封存(第 N 轮)` / `🔒 已封存 · 只读`)、
**模拟服务重启**、**清空重来**(带确认,会解除封存并开启新一轮)。

新增 **「核验并封存(源端 SHA-256 验收)」** 面板(位于字节视图上方):

1. 在「预期 SHA-256」填入源端给出的 64 位十六进制摘要
   (大小写均可;演练时可点「填入当前镜像摘要」自动填充,正式验收以源端为准);
2. 点 **核验并封存**:面板显示扫描进度(已读字节/总字节与进度条);
   扫描期间代理 A/B 面板仍可领锁、写入;
3. 结果:
   - 摘要一致且扫描期间无改写/清空 → 徽标变「🔒 已封存 · 只读」,面板显示
     **封存后的 SHA-256、预期摘要、封存时间与轮次**;A/B 的领锁/换领/写入按钮禁用,
     服务端对这些操作一律返回 409;
   - 摘要不符 → 红色原因,并列示**预期 vs 实际**摘要,镜像保持可写,可改摘要后「重新核验」;
   - 扫描期间检测到写入改写 → 核验作废(`stale`),提示重新核验;
   - 核验途中点了「清空重来」→ 旧请求被轮次栅栏拒绝,不会封存新一轮;
     清空后面板回到「可写 · 第 N+1 轮」。

其余原有面板不变:文件字节 hex 视图(按锁状态着色)、代理 A/B 操作面板、
锁表(行内释放/换领)、事件日志。

推荐的封存并发演练:

```bash
# 终端 1:用带扫描延迟的临时库启动服务(或直接 docker compose up)
DB_PATH=/tmp/seal.db VERIFY_STEP_DELAY_MS=120 GRACE_SECONDS=2 PORT=8000 \
  python3 app.py
# 终端 2:运行新增自测(它也可以完全自启临时服务,见下)
python3 test_seal.py --external     # 对上面的服务跑 46 项
```

## API

| 方法 | 路径 | 参数(JSON) | 说明 |
|---|---|---|---|
| POST | `/api/acquire` | `agent, start, end` | 领锁;封存后 409(`sealed:true`) |
| POST | `/api/release` | `agent, token` | 释放(封存后仍允许,仅清理锁) |
| POST | `/api/reclaim` | `agent, old_token` | 暂留期换领;封存后 409 |
| POST | `/api/write` | `agent, token, offset, data` | 写入(hex);封存后 409 |
| POST | `/api/verify` | `expected`(64 hex SHA-256) | 按偏移顺序扫描整份镜像并尝试封存;成功 `200 sealed:true`;不符/改写/旧轮次 `409`,载荷 `code=mismatch|stale|sealed` |
| GET  | `/api/digest` | – | 计算当前镜像 SHA-256(演练辅助) |
| POST | `/api/restart` | – | 模拟重启(active→grace,与真实重启同恢复路径;封存状态不变) |
| POST | `/api/reset` | – | 清空字节/锁表、**轮次 +1、解除封存、作废旧核验**,返回 `round` |
| GET  | `/api/state` | – | 字节、锁表、事件、时间,以及 `seal` 封存/核验快照 |

`/api/state` 的 `seal` 对象字段:

```json
{
  "sealed": false, "round": 1,
  "seal_sha256": "", "seal_expected": "", "seal_at": null, "seal_round": null,
  "verify_status": "idle|scanning|mismatch|stale|sealed",
  "verify_expected": "", "verify_actual": "", "verify_error": "",
  "verify_at": null, "verify_progress": 0
}
```

## 核验封存语义要点

- **偏移顺序扫描**:扫描循环严格按 `off` 升序、每块 32 字节读取 `file_bytes`,
  用 `hashlib.sha256` 顺序喂入原始字节;块间释放全局互斥锁并可按
  `VERIFY_STEP_DELAY_MS` 节流,因此扫描/摘要期间写入请求照常提交。
- **版本栅栏**:每次成功写入在同一事务内把 `meta.write_seq +1`;
  每次「清空重来」把 `meta.round +1` 并清空 `verify_token` 与封存标记。
  核验开始时记下 `(round, write_seq, req_id)`;分块过程中与封存提交前两次复查:
  - 轮次变化 → 旧请求返回 `stale`,**即使新轮次字节与预期完全相同也不封存**;
  - `verify_token` 被更新的核验顶替 → 旧请求作废;
  - `write_seq` 变化 → 扫描期间发生过改写,摘要不可信,返回 `stale` 并提示重试;
  - 摘要不等 → `mismatch`,返回预期/实际,不写封存标记,镜像保持可写;
  - 全部通过 → 在持有互斥锁的同一事务内置 `sealed=1 / seal_sha256 / seal_at /
    seal_round`,并写「封存」事件。检查与封存原子完成,写入无法插在中间。
- **只读强制**:领锁、换领、写入三个入口在锁校验之前先查 `sealed`,
  命中即记事件并返回 409(响应带 `sealed:true` 与封存摘要);网页同步禁用按钮。
- **重启持久**:封存状态全部在 SQLite `meta` 表;进程重启 `boot()` 只做建库/播种与
  锁恢复,从不清除 `sealed`。新进程打开同一库后 `/api/state` 仍为已封存,
  三个写入口继续 409。
- **新一轮**:只有「清空重来」会解除封存并把轮次 +1,随后字节全零、锁表清空,
  可正常领锁/写入/重新核验。锁号计数 `next_token` 仍单调不归零。
- 既有锁状态机与暂留语义不变(见下)。

## 本次实际改动(2026-12-01)

`app.py`(单文件,626 → 1000 行):

1. 新增 `hashlib`/`uuid` 导入与 `SHA256_RE`、`SCAN_CHUNK`、
   `VERIFY_STEP_DELAY_MS` 配置。
2. `meta` 表新增 13 个键的默认值(`round`、`write_seq`、`sealed`、
   `seal_sha256/expected/at/round`、`verify_token/status/expected/actual/error/at/progress`),
   `init_db()` 对旧库 `INSERT OR IGNORE` 平滑补键,无需迁移脚本。
3. 新增 `meta_get/meta_set/current_round/is_sealed/seal_unavailable/seal_state`
   辅助函数。
4. 新增 `POST /api/verify`(分块偏移扫描 + 轮次/序号/请求号三重栅栏 + 原子封存)
   与 `GET /api/digest`。
5. `POST /api/acquire`、`/api/reclaim`、`/api/write` 在事务内最前面加封存拦截;
   成功写入同事务递增 `write_seq`。
6. `POST /api/reset` 改为轮次 +1、解除封存、作废旧核验、清零序号。
7. `GET /api/state` 增加 `seal` 快照(封存标志/摘要/时间/轮次/核验进度与结果)。
8. 网页新增「核验并封存」面板、顶部封存徽标、进度条、不符/作废原因区、
   「填入当前镜像摘要(演练)」;封存时禁用所有 `.mut`(领锁/换领/写入)按钮,
   清空确认文案更新;抽取的内嵌 JS 通过 `node --check`。
9. `docker-compose.yml` 增加 `VERIFY_STEP_DELAY_MS: "100"`;
   `.dockerignore` 增加 `test_seal.py`。
10. 新增 `test_seal.py`(46 项断言,可自启临时服务;`--external` 可打已有服务)。

未改动:`requirements.txt`(仍仅 Flask)、`Dockerfile`、锁状态机、
`test_flow.py`。

## 验证结果(本机 Python 3.11.2 + Flask 3.1.3)

1. **原有回归**:`BASE_URL=http://127.0.0.1:8102 GRACE_SECONDS=2 python3 test_flow.py`
   → **25/25 全部通过**(含冲突/越界/无效锁/越界写入拒绝且内容不变、重启可读、
   暂留拒绝与无冲突操作、换领一次、逾期释放)。本次为提速用 2s 暂留;
   30s 真实等待路径代码未改动(基线 README 记录过 30s 全量通过)。
2. **新增封存自测**:`python3 test_seal.py`(脚本自启临时服务,
   `VERIFY_STEP_DELAY_MS=120`,并启动第二个全新进程打开同一 SQLite)
   → **46/46 全部通过**,关键项:
   - 非法摘要 400;错误摘要 409 `code=mismatch`,原因含预期/实际,未封存且写入仍受理;
   - 正确摘要 → `200 sealed:true`,`/api/state` 显示封存摘要/预期/时间/轮次,
     首页含核验入口;
   - 封存后领锁/换领/写入均 409 且 `sealed:true`,字节不变;模拟重启后仍只读;
   - **新进程打开同一 DB**:封存标志与摘要保持,领锁/换领/写入仍 409;
   - 清空重来 → 轮次 +1、封存清除、全零字节,新一轮可领锁写入;
   - **扫描期间写入**:写入请求 200 被受理;旧核验返回 409 `code=stale`
     ("扫描期间镜像被写入改写…请重新核验"),状态 `stale`、未封存;
     按新摘要重新核验成功封存;
   - **扫描期间清空重来(相同全零内容)**:旧请求返回 409 `code=stale`
     ("旧请求不会封存新一轮"),状态未封存、轮次为新轮;新一轮用同一全零摘要
     重新核验可成功封存。
3. 静态检查:`python3 -m py_compile app.py test_seal.py` 通过;
   内嵌 JS 抽取后 `node --check` 通过;`docker-compose.yml` 经 PyYAML 解析结构正确。
4. 冒烟:`GET /` 200 且包含新面板;`/api/digest` 与本地 `hashlib` 一致;
   `/api/state` 的 `seal` 字段完整。

## 余项与限制

- **本沙箱没有 Docker/Podman,也无法向进程发信号(kill(2) 被环境拒绝)**:
  `docker compose up --build` 未实际构建运行;compose YAML 已校验、
  Dockerfile 仅 `COPY app.py` 且无新依赖,请在有 Docker 的环境执行
  `docker compose up --build` 复核页面与健康检查。
- 「服务重启保持只读」用**第二个全新 Python 进程打开同一 SQLite 文件**验证
  (等价于 `boot()` 启动恢复路径);因沙箱禁止信号,未做字面的 kill 旧进程再启动。
  封存状态在 `meta` 表,真实 `docker compose restart`/容器重建挂卷后同样从盘恢复。
- 单进程设计(`threading` 互斥 + SQLite 单写者 + WAL)。若改多 worker
  (gunicorn 多进程),核验的「序号检查-封存」需下沉为 `BEGIN IMMEDIATE` 事务或
  引入跨进程锁;当前 Flask 开发服务器 `threaded=True` 已满足演练并发。
- `VERIFY_STEP_DELAY_MS` 是演练节流旋钮,生产验收大镜像时可设 `0`(扫描本身按块
  顺序读,不持全局锁);扫描耗时取决于镜像大小与 SQLite。
- 代理身份仅为字符串、无认证;封存接口同样无鉴权(与原演练一致)。
- 改 `FILE_SIZE` 需先删除数据卷/库文件,否则以库内现有字节数为准。
