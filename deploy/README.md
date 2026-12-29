# 只读观测台容器部署

本目录提供两个独立生产镜像的示例配置与部署步骤。示例只使用保留的 `.invalid` 域名和占位值，不含真实密钥、账号或地址。实际配置、凭据和 CA 均从容器外部只读挂载或通过受保护的环境传入。

字段与参数的唯一来源：

- Server CLI、迁移、用户、采集凭据和 TLS 入口：[internal/server/cli.go](../internal/server/cli.go)
- Server 存储与自动迁移：[internal/store/store.go](../internal/store/store.go)
- 通知配置、外发箱与模拟出口：[internal/notify](../internal/notify/)、[internal/server/notify.go](../internal/server/notify.go)、[internal/store/notifications.go](../internal/store/notifications.go)
- Agent 配置字段与路径解析：[internal/agent/run_config.go](../internal/agent/run_config.go)
- Agent 本地 SQLite 队列：[internal/uploadqueue/queue.go](../internal/uploadqueue/queue.go)
- 只读接入、权限、能力降级与 PID 命名空间：[docs/接入与能力自检.md](../docs/接入与能力自检.md)

## 镜像边界

Dockerfile 使用已提交 Go 源码和 [internal/server/webdist](../internal/server/webdist) 中的内嵌 Vue 产物，以 `CGO_ENABLED=0` 静态构建 Linux/amd64 二进制；Alpine 运行层带 CA 证书，以非 root 用户运行单一应用可执行文件。

| 镜像 | 构建目标 | 默认入口 | 端口 | 持久路径 | 外部依赖 |
| --- | --- | --- | --- | --- | --- |
| 数据库机 Agent | `agent` | `loadmon-agent run --config /etc/loadmon/agent.json` | 无入站端口 | `/var/lib/loadmon-agent` | 无外部数据库或队列；仅主动出站连接 Server 和 MySQL |
| 观测台 Server | `server` | `loadmon-server serve --database /var/lib/loadmon-server/loadmon.db` | `8443/tcp` HTTPS | `/var/lib/loadmon-server` | 无外部数据库或队列；SQLite 与内嵌 Vue 均在镜像内 |

两个运行镜像均以 UID/GID `10001:10001` 执行，不包含 shell 级初始化脚本，不声明特权能力。建议运行时再加 `--read-only`、`--tmpfs /tmp:rw,noexec,nosuid,size=16m`、`--cap-drop ALL` 和 `--security-opt no-new-privileges:true`。

### 构建

基础镜像固定为 `golang:1.26.5-bookworm` 与 `alpine:3.22`，二进制固定面向 Linux/amd64：

```sh
docker build --platform linux/amd64 --target agent -t loadmon-agent:local --build-arg VERSION=local .
docker build --platform linux/amd64 --target server -t loadmon-server:local --build-arg VERSION=local .
```

默认使用已提交的 `internal/server/webdist`，镜像构建不执行 npm。需要更新面板时，先在 `web/` 按根 [README](../README.md) 重新构建并提交嵌入产物。镜像版本记录在 OCI 标签 `org.opencontainers.image.version`，可用 `docker image inspect` 查看，不需要额外暴露版本或健康数据接口。

## Server 初始化与启动

Server 的持久卷固定为命名卷挂载到 `/var/lib/loadmon-server`：

| 路径 | 内容 | 重启后的行为 |
| --- | --- | --- |
| `/var/lib/loadmon-server/loadmon.db` | SQLite 历史、用户、采集凭据哈希与撤销状态、迁移 | 同一卷重启或换容器后保留 |
| `/var/lib/loadmon-server/tls` | `ca.crt`、`server.crt`、`server.key` 与 CA 密钥 | 同一卷重启或换容器后保留 |

初始化命令必须挂载同一个卷。镜像默认用户为 `10001:10001`；使用宿主机目录绑定挂载时，先将目录所有者调整为 `10001:10001`。
以下一次性命令由镜像 ENTRYPOINT 调用 `loadmon-server`，因此镜像名后直接写子命令。

### 1. 初始化 TLS

将 `loadmon.example.invalid` 和 `--host` 参数替换为内网访问名或管理地址：

```sh
docker volume create loadmon-server-data
docker run --rm \
  -v loadmon-server-data:/var/lib/loadmon-server \
  loadmon-server:local \
  tls init \
  --directory /var/lib/loadmon-server/tls \
  --host loadmon.example.invalid
```

`tls init` 不会覆盖已有文件；文件缺失时服务拒绝启动，避免误用无 TLS 的暴露方式。Agent 只复制其中的 `ca.crt` 作为信任锚。

### 2. 显式迁移

`serve` 打开 SQLite 时也会执行同样的幂等迁移；独立执行 `migrate` 可把迁移失败与启动失败分开定位：

```sh
docker run --rm \
  -v loadmon-server-data:/var/lib/loadmon-server \
  loadmon-server:local \
  migrate \
  --database /var/lib/loadmon-server/loadmon.db
```

### 3. 创建内部用户

密码只从标准输入或 `LOADMON_NEW_USER_PASSWORD` 读取，不进入命令参数：

```sh
docker run --rm -i \
  -v loadmon-server-data:/var/lib/loadmon-server \
  loadmon-server:local \
  user add \
  --database /var/lib/loadmon-server/loadmon.db \
  --username duty
```

### 4. 创建或撤销采集凭据

`credential create` 只在本次标准输出打印一次明文 token，SQLite 只保存哈希。将 token 写入数据库机的受限文件后立即清理终端输出；不要写入仓库、镜像、日志或普通环境文件。

```sh
docker run --rm \
  -v loadmon-server-data:/var/lib/loadmon-server \
  loadmon-server:local \
  credential create \
  --database /var/lib/loadmon-server/loadmon.db \
  --instance-id example-db-01 \
  --alias "示例数据库" \
  --instance-number db-001 \
  --target-database example_target

docker run --rm \
  -v loadmon-server-data:/var/lib/loadmon-server \
  loadmon-server:local \
  credential revoke \
  --database /var/lib/loadmon-server/loadmon.db \
  --credential-id <credential-id>
```

凭据哈希和撤销时间都保存在同一 SQLite 卷中，Server 容器重启后仍然有效；撤销一个凭据不会改动其他实例。

### 5. 启动 Server

镜像默认入口固定为 HTTPS `0.0.0.0:8443`，数据库、证书、私钥和 `--cookie-secure` 均指向上述固定路径。示例文件 [server.env.example](server/server.env.example) 只覆盖可选会话时长。

```sh
docker run -d --name loadmon-server \
  --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=16m \
  --cap-drop ALL \
  --security-opt no-new-privileges:true \
  -p 127.0.0.1:8443:8443 \
  -v loadmon-server-data:/var/lib/loadmon-server \
  --env-file deploy/server/server.env.example \
  loadmon-server:local
```

`-p 127.0.0.1:8443:8443` 仅用于本机冒烟；生产发布时绑定到内部管理地址或内网入口。镜像内置 `HEALTHCHECK` 只在容器内请求 `https://127.0.0.1:8443/login` 并丢弃响应，不暴露数据库、配置或实例数据。状态用 `docker inspect` 查看。Server 不需要外部数据库、消息队列或额外应用进程。

通知默认关闭。需要启用时，通过受保护的运行时环境提供 `LOADMON_PANEL_ORIGIN`（HTTPS 面板域名 origin）、`LOADMON_FEISHU_WEBHOOK` 与可选的 `LOADMON_FEISHU_SIGN_SECRET`，不要把 webhook 或签名密钥写入镜像、仓库或普通配置文件。`LOADMON_NOTIFY_INTERVAL` 或 `serve --notify-interval` 调整后台调度间隔，`LOADMON_NOTIFY_TIMEOUT` 或 `--notify-timeout` 调整请求时限。外发箱对每个事件阶段最多保留一条逻辑记录，但飞书 webhook 缺少幂等确认，真实投递为至少一次；超时、丢确认或重启租约恢复可能重复发送同一逻辑消息。只读状态与手动运行：

```sh
docker run --rm \
  -v loadmon-server-data:/var/lib/loadmon-server \
  --env-file /etc/loadmon/notify.env \
  loadmon-server:local \
  notify status --database /var/lib/loadmon-server/loadmon.db

docker run --rm \
  -v loadmon-server-data:/var/lib/loadmon-server \
  --env-file /etc/loadmon/notify.env \
  loadmon-server:local \
  notify run --database /var/lib/loadmon-server/loadmon.db --limit 100
```

## Agent 配置与启动

Agent 将配置与秘密分开传入：

| 内容 | 容器路径/方式 | 说明 |
| --- | --- | --- |
| 非敏感配置 | `/etc/loadmon/agent.json:ro` | 字段见 [agent.json.example](agent/agent.json.example) 与 [run_config.go](../internal/agent/run_config.go) |
| Server CA | `/etc/loadmon/tls/ca.crt:ro` | 从 Server 初始化步骤的 `ca.crt` 复制 |
| Agent token | `/run/secrets/loadmon-agent-token:ro` | 由 `credential create` 生成，建议文件挂载；也可用 `LOADMON_AGENT_TOKEN` |
| MySQL DSN | 环境变量 `LOADMON_MYSQL_DSN` | 只从运行时环境传入，不接受 JSON 字段或命令行参数 |
| 本地 SQLite 队列 | `/var/lib/loadmon-agent/agent-queue.db` | 配置中的 `queue_path` 固定到 `/var/lib/loadmon-agent` 持久卷 |

示例配置中的 `loadmon.example.invalid`、`example_target` 和 `mysql_pid` 均为占位值。部署时替换为内网 Server 地址、实际目标库及目标 PID 命名空间中的 `mysqld` 进程号。DSN 仍使用占位形式：

```text
monitor:<password>@tcp(<mysql-host>:<port>)/<target-db>?timeout=5s
```

DSN 与 `target_database` 同时给出库名时必须一致。不要把 DSN、token 或密码写进 `agent.json`；程序会拒绝未知字段和命令行 DSN/token 参数，错误只输出稳定代码。

### 运行方式

Agent 镜像没有 `EXPOSE`，不监听任何端口，不挂载 `/var/run/docker.sock`，也不接受远程命令或 SQL 下发。它只主动出站：向 Server 发送 HTTPS 批次，并通过受限账号连接配置中的 MySQL（以及显式开启时才访问的应用指标端点，默认关闭）。运行时不要添加 `--privileged`、`--cap-add` 或端口发布。

目标 MySQL 在目标容器中并允许共享其 PID 命名空间时，使用同一隔离私网并加入目标容器的 PID 命名空间。`mysql-example`、`loadmon-target` 和宿主机路径均需替换为现场值：

```sh
docker volume create loadmon-agent-queue
docker run -d --name loadmon-agent \
  --pid=container:mysql-example \
  --network loadmon-target \
  --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=16m \
  --cap-drop ALL \
  --security-opt no-new-privileges:true \
  --mount type=bind,source=/etc/loadmon/agent.json,target=/etc/loadmon/agent.json,readonly \
  --mount type=bind,source=/etc/loadmon/tls/ca.crt,target=/etc/loadmon/tls/ca.crt,readonly \
  --mount type=bind,source=/etc/loadmon/secrets/agent.token,target=/run/secrets/loadmon-agent-token,readonly \
  --env-file /etc/loadmon/mysql.env \
  -v loadmon-agent-queue:/var/lib/loadmon-agent \
  loadmon-agent:local
```

`--env-file` 指向宿主机上权限受控的文件，其中提供 `LOADMON_MYSQL_DSN`；该文件不属于本仓库。目标 MySQL 重建后必须重建 Agent 容器，使 PID 命名空间绑定和 `mysql_pid` 与新的进程一致。

### 宿主 MySQL 与容器 MySQL 的差异

Agent 只能读取自身 PID 命名空间中可见的 `/proc/<mysql_pid>` 和线程 TID。`mysql_pid` 必须指向该命名空间里的目标 `mysqld`，绝不能填成 Agent 自己的进程号。

| 目标 | 网络与账号来源 | PID `/proc` 与线程映射 | 权限/风险边界 |
| --- | --- | --- | --- |
| 宿主 MySQL | Agent 容器需经授权私网地址或宿主网络访问 MySQL；MySQL 账号的 host 必须匹配 Agent 所在容器/网络来源，不能假设容器 `127.0.0.1` 是宿主 | 推荐经现场允许时使用 `--pid=host`，将 `mysql_pid` 设为宿主命名空间的 `mysqld` PID；若保持独立命名空间，Agent 看不到目标进程和 TID，`thread_mapping` 与进程/线程 CPU 归因降级 | `--pid=host` 会扩大进程可见范围；不授予额外 capability。`hidepid` 或安全策略阻止读取时只报告权限/不可验证降级 |
| 容器 MySQL | Agent 与目标 MySQL 放入同一隔离私网，DSN 使用目标容器名或私网名；账号 host 匹配 Agent 容器/网络来源 | 使用 `--pid=container:<mysql-container>` 加入目标命名空间，`mysql_pid` 取目标命名空间中 `mysqld` 的 PID；独立 PID 命名空间时只能保留数据库内证据，线程映射与进程 CPU 归因降级 | 不需要 Docker socket、额外 capability 或特权容器。共享命名空间可见目标容器进程；目标容器重建时一并重建 Agent |

取 PID 时在目标命名空间内核对，例如对允许的容器执行 `docker exec mysql-example pidof mysqld`。MySQL 5.7.9+ 才提供 `THREAD_OS_ID`，线程池等场景可能缺项；即使共享命名空间，也由能力检查确认本地 `/proc` 与 TID 是否真的可读，不能只看容器启动参数。

### 只读 MySQL 账号与宿主/容器授权

数据库账号必须是受限只读账号，只授予目标库可见性和所需只读查询权限；禁止写入、DDL、账户管理、配置修改、`SUPER`、`RELOAD` 及远程 SQL/KILL。固定查询和准确权限范围以 [queries.go](../internal/mysqlro/queries.go) 与 [接入与能力自检](../docs/接入与能力自检.md) 为准，部署侧只需核对：

- 账号能读取目标库，以及 `performance_schema` 中计划使用的 `setup_consumers`、`setup_instruments`、语句当前/摘要/历史表、`threads`；锁能力按现场是否接受额外权限配置。
- `SHOW GLOBAL STATUS`/启动代次所需读取可用；MySQL 5.7 的 `INNODB_TRX`、`INNODB_LOCK_WAITS` 需要可选 `PROCESS` 权限，仅在现场接受时授予，否则锁证据按能力降级。
- 不替用户开启监控项；`performance_schema` 消费者、插桩或线程历史关闭时，只报告 `disabled`/降级及结论影响。
- 宿主 MySQL 与容器 MySQL 使用同一组数据库内权限；差异在于 Agent 到 MySQL 的私网路由、账号的 host 匹配来源，以及 Agent 是否能通过 PID 命名空间读取目标 `/proc`。

缺少权限、监控项关闭、命名空间隔离或 TID 不可见时，能力报告必须显示对应缺项；不得补零、伪造映射或把未知归因给 SQL。

## 升级与清理

重启容器时保持同名卷、配置、token、CA 和端口映射不变，Server 会保留历史、用户、凭据、TLS 与撤销状态，Agent 会保留未发送的 SQLite 队列并继续补传。删除容器不会删除命名卷；只有显式删除命名卷才会丢失上述状态。

升级步骤：

1. 用新的 `VERSION` 构建候选镜像，保持原镜像标签可回退。
2. 先停止对应容器，备份命名卷及外部配置/秘密文件。SQLite 含 WAL 文件，备份前必须停进程，或使用站点的一致性卷快照。
3. Server 先用新镜像对同一卷执行迁移子命令 `migrate --database /var/lib/loadmon-server/loadmon.db`；成功后再用相同卷和固定 TLS 路径启动新容器，核对健康状态、登录、历史、凭据和撤销结果。若迁移或验证失败，恢复升级前卷快照并退回旧镜像。
4. Agent 可独立升级：停止旧容器后用新镜像挂载同一队列卷、配置、token、CA 及原 PID/网络映射启动，确认能力报告与补传恢复；Server/Agent 协议版本不兼容时回退整套版本。

清理分两类：删除容器、旧镜像、示例配置和宿主机秘密文件属于常规清理；删除 `loadmon-server-data` 或 `loadmon-agent-queue` 属于不可逆数据销毁，会同时清除历史、用户、凭据、撤销状态、TLS 或待补传队列。不要使用范围过大的 prune 命令。本方案没有需要额外清理的外部数据库、消息队列或旁路应用进程。
