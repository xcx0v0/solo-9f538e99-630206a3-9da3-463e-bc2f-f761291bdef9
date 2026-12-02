# 双路恢复 · 定长虚拟盘租约服务

两路恢复程序共用一张**定长虚拟盘**。任一方进度慢时，值班员可以把尾段字节
移交（handoff）给另一方；所有写入都凭**排他字节范围锁**进行，带请求号重试
只返回原结果。服务用 Flask 编写，`docker compose up` 启动，磁盘镜像、锁表、
移交账本全部落在持久卷里，重启后继续可用。

## 快速开始

```bash
docker compose up --build      # 打开 http://localhost:8000
```

卷 `disk-data` 里保存：

| 文件 | 内容 |
| --- | --- |
| `data/disk.img` | 定长盘面（默认 8192 字节，`DISK_BYTES` 可调） |
| `data/state.db` | SQLite（WAL）：锁、移交账本、暂停写入、各请求的结果缓存 |

页面提供申领锁、写盘、读回、暂停写入、继续、移交尾段、移交记录与按序号
回放锁面。所有动作也可以在命令行用 `curl` 完成，见下文。

## 核心语义

**锁（lease）** = `[lo, hi)` 的排他字节范围 + 客户端名。活动锁之间互不重叠。

**写入**必须整笔落在一把**活动锁**内，且这些字节没有被任何其他活动锁占用，
否则整笔拒绝（`status: rejected`），一个字节也不写。

**移交**把原锁在 `split` 处切开：

* 原锁号不变，缩成 `[lo, split)`，原客户端继续用这个锁号写前段；
* 接手方拿到**新锁号**，覆盖 `[split, hi)`；
* 切分与新锁在**同一个 SQLite 事务**里提交，双方范围同时生效；
* 同一个 `request_id` 重试移交只返回原结果，不会再切一次。

**落盘前暂停（hold）**：写入先登记、把内容存进账本，但不碰盘面；此时其他写入、
移交照常进行。继续时按**当前**锁面重新判定：

* 只要范围碰到已移交的字节 → 整笔退回（`status: returned`），不写任何字节；
* 范围完全落在自己当前锁区内 → 写盘；重复继续只返回原结果。

## HTTP 接口

客户端名走 `X-Client-Id`（或 body 里的 `client_id`），写操作走 `X-Lease-Id`，
所有变更请求带 `X-Request-Id`（或 body 里的 `request_id`）。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/leases` | 申领锁 `{client_id, lo, hi, request_id}` |
| GET | `/api/leases` | 列出全部锁 |
| GET | `/api/leases/<id>` | 单把锁当前区间 |
| DELETE | `/api/leases/<id>` | 释放锁 |
| POST | `/api/leases/<id>/handoff` | 移交尾段 `{to_client, split, request_id}` |
| GET | `/api/handoffs/<request_id>` | 按请求号取移交结果（重启后仍可用） |
| POST | `/api/writes` | 凭锁写盘 `{lo, hi, data_hex \| text, pad_byte, request_id}` |
| POST | `/api/holds` | 同参数，但停在落盘前 |
| GET | `/api/holds` | 列出暂停中的写入 |
| POST | `/api/holds/<request_id>/continue` | 继续（写盘或整笔退回） |
| GET | `/api/leases/<id>/read?lo=&hi=` | 凭锁读回 |
| GET | `/api/disk?lo=&hi=` | 裸读盘面（运维用） |
| GET | `/api/status` | 锁面、尾段、移交记录、暂停列表 |
| GET | `/api/history?seq=` | 按移交序号回放当时的锁面 |

```bash
# 申领 [0,512)，写入前段
curl -sX POST localhost:8000/api/leases -H 'Content-Type: application/json' \
  -d '{"client_id":"A","lo":0,"hi":512,"request_id":"L1"}'
curl -sX POST localhost:8000/api/writes -H 'Content-Type: application/json' \
  -H 'X-Lease-Id: 1' -d '{"lo":0,"hi":8,"text":"HEADTWO!","request_id":"W1"}'

# 把 [384,512) 交给 B
curl -sX POST localhost:8000/api/leases/1/handoff -H 'Content-Type: application/json' \
  -d '{"to_client":"B","split":384,"request_id":"H1"}'

# B 用新锁号写尾段
curl -sX POST localhost:8000/api/writes -H 'Content-Type: application/json' \
  -H 'X-Lease-Id: 2' -d '{"lo":400,"hi":420,"text":"BTAIL","pad_byte":46,"request_id":"W2"}'

# 同一个移交请求号重试——返回原结果
curl -sX POST localhost:8000/api/leases/1/handoff -H 'Content-Type: application/json' \
  -d '{"to_client":"B","split":384,"request_id":"H1"}'
```

`scripts/demo_handoff.py` 把上面这条链路连同暂停/继续跑一遍：

```bash
docker compose up -d && python3 scripts/demo_handoff.py http://127.0.0.1:8000
```

## 一致性

写入盘面与账本在同一事务里：先 `BEGIN IMMEDIATE` 拿写锁，再写盘 + `fsync`，
最后提交。SQLite 用 WAL + `synchronous=FULL`。进程重启后盘面、锁、移交结果
都从卷里恢复，重复请求按 `request_id` 返回缓存的结果。

同一时刻只有一个进程写这份卷——服务是单实例的；多副本需要外部协调锁，
不在本服务承诺范围（见「待补」）。

## 测试

```bash
python3 -m pip install -r requirements.txt pytest
python3 -m pytest -q
```

## 待补 / 已知限制

* **单实例**：SQLite 文件锁只保护一个进程里的多线程；跑多副本要换成
  Postgres 或外部租约服务。
* **盘面回放**：`/api/history` 能回放锁面（谁在哪个序号持有哪些字节），
  不提供整盘按时间点回滚。需要的话得加分块快照或操作日志重放。
* **移交不可撤销**：切分提交后没有"收回尾段"接口，只能由接手方再切回去。
* **无鉴权**：`X-Client-Id` 不受校验，只适合可信内网/演练环境。
* **暂停是服务端状态**：暂停期间进程崩溃，重启后仍可继续（账本在盘上），
  但如果客户端丢了自己的 `request_id` 就没有查询入口，需要值班员从
  `/api/status` 的 `held` 列表里找。
* **容量**：盘面固定 `DISK_BYTES`，不支持热扩容；盘面被改大小时服务启动
  会报错，需显式迁移。
* 前端只做操作台，没有登录与操作审计（交接记录在日志里，但没有操作人字段）。
