# MySQL Load Monitor

面向 MySQL 5.7 的只读负载诊断工具。数据库变慢时，可以从实例总览进入事件，按时间回放 SQL 摘要、活跃语句、锁等待和 CPU 变化，判断哪些工作量先上升、哪些请求随后受影响。

Agent 在数据库机上读取 MySQL 监控表和 Linux 进程信息，主动通过 HTTPS 上报。Server 用 SQLite 保存历史数据，提供登录、事件详情和回放页面。网络中断时，Agent 用本地 SQLite 队列暂存数据。可选接入 Spring Boot 指标和飞书通知。

**适用范围**　建议先在受控内网试用。采集端不会修改 MySQL 配置。监控项关闭、权限不足或线程映射缺失时，部分结论会保留为未知。上线前请在自己的负载下评估采集开销和诊断准确率。

[Docker 部署与升级](deploy/README.md) · [MySQL 权限与自检](docs/接入与能力自检.md) · [Agent 配置示例](deploy/agent/agent.json.example) · [Server 环境变量](deploy/server/server.env.example)

## 部署

Docker 用户请按[容器部署指南](deploy/README.md)构建 Linux/amd64 镜像、初始化持久卷并启动两个容器。

以下为 Linux 二进制部署，使用 Bash、Go 1.25 或更高版本，Server 初始化还需要 jq。将 `loadmon.example.invalid` 换成浏览器和 Agent 都能解析的 Server 内网域名，`example_target` 换成目标库名。仅向管理端和 Agent 开放 Server 的 TCP 8443 端口。Agent 无需入站端口。

### 1. 构建

在仓库根目录执行。仓库已包含内嵌面板，部署时无需 Node.js。

```bash
mkdir -p bin
go build -trimpath -o bin/loadmon-server ./cmd/loadmon-server
go build -trimpath -o bin/loadmon-agent ./cmd/loadmon-agent
go build -trimpath -o bin/loadmon ./cmd/loadmon
```

将 `loadmon-server` 放到观测台主机，将 `loadmon-agent` 和自检工具 `loadmon` 放到数据库机。两台主机各自使用专用非 root 账号，在运行目录下准备 `bin/` 存放可执行文件、`data/` 持久保存数据。以下命令均从运行目录执行。

### 2. 初始化 Server

首次部署时生成证书、迁移数据库、创建登录用户并注册一个采集实例。登录密码长度为 8～72 字节。

```bash
umask 077
mkdir -p data
server=./bin/loadmon-server
db=data/loadmon.db
"$server" tls init --directory data/tls --host loadmon.example.invalid
"$server" migrate --database "$db"
read -rsp '设置登录密码: ' password && echo
printf '%s\n' "$password" | "$server" user add --database "$db" --username admin
unset password

set -o pipefail
"$server" credential create --database "$db" \
  --instance-id db-01 --alias "业务库" --instance-number mysql-01 \
  --target-database example_target | jq -er '.token' > data/db-01.token
```

令牌只在签发时显示一次，请确认命令成功且文件非空，避免重复重定向覆盖。通过受保护的通道将下列文件复制到数据库机，仅允许运行账号读取。私钥留在 Server。每个实例单独注册，使用不同的实例 ID 和编号。

| Server 源文件 | 数据库机目标文件 |
| --- | --- |
| `data/db-01.token` | `data/agent.token` |
| `data/tls/ca.crt` | `data/ca.crt` |

### 3. 启动并验证 Server

```bash
./bin/loadmon-server serve --database data/loadmon.db \
  --listen 0.0.0.0:8443 --tls-cert data/tls/server.crt \
  --tls-key data/tls/server.key --cookie-secure
```

在数据库机验证证书和连通性。在管理端信任经核验的 CA 后，用浏览器打开同一地址，以 `admin` 登录。

```bash
curl --cacert data/ca.crt -fsS https://loadmon.example.invalid:8443/login -o /dev/null
```

### 常驻只读采集

在数据库机准备能访问目标库、读取所需 `performance_schema` 表的只读账号。锁等待分析可能需要额外的 `PROCESS` 权限，详见[权限清单](docs/接入与能力自检.md#只读账号)。先核对目标 mysqld 的 PID，再运行自检。

```bash
umask 077
pgrep -a -x mysqld
read -rsp 'MySQL DSN: ' LOADMON_MYSQL_DSN && echo
export LOADMON_MYSQL_DSN
./bin/loadmon capability --instance-id db-01 --timeout 10s
```

DSN 格式为 `monitor:<password>@tcp(127.0.0.1:3306)/example_target?timeout=5s`。自检退出码为 0 时仍需查看各项能力状态。确认目标库和权限后，创建 `data/agent.json`，将示例 PID `12345` 换成上一步确认的值。

```json
{
  "server_url": "https://loadmon.example.invalid:8443",
  "instance_id": "db-01",
  "target_database": "example_target",
  "mysql_pid": 12345,
  "ca_file": "ca.crt",
  "token_file": "agent.token",
  "queue_path": "agent-queue.db"
}
```

在设置 DSN 的终端启动 Agent。

```bash
./bin/loadmon-agent run --config data/agent.json
```

回到总览，确认实例在线、采集时间持续更新，并检查能力报告。两个进程均以前台方式运行，长期运行时可交给 systemd 管理，保持工作目录和运行账号一致，通过受限环境文件注入 DSN。

## 配置速查

Agent 的相对路径以 JSON 文件所在目录为基准。未知字段会导致配置加载失败。完整字段见 [Agent 配置解析](internal/agent/run_config.go)。

| 配置 | 用途与默认值 |
| --- | --- |
| `instance_id`、`target_database` | 与注册信息一致。DSN 中的库名也须匹配 |
| `mysql_pid` | Agent 所在 PID 命名空间中的 mysqld 进程号。目标重启后需要重新核对 |
| `LOADMON_MYSQL_DSN` | 仅通过环境变量传入，不写入 JSON |
| `token_file` | 优先读取文件，未指定时读取 `LOADMON_AGENT_TOKEN` |
| `collection_timeout`、`request_timeout` | 采集与上报请求的超时，默认分别为 `2s`、`10s` |
| `reconnect_delay`、`status_interval` | 重连等待与状态上报间隔，默认分别为 `5s`、`10s` |
| `LOADMON_SESSION_TTL` | Server 登录会话时长，例如 `8h` |
| `LOADMON_PANEL_ORIGIN`、`LOADMON_FEISHU_WEBHOOK` | 启用飞书通知时设置面板 HTTPS 来源地址和机器人地址。签名密钥可通过 `LOADMON_FEISHU_SIGN_SECRET` 提供 |

## 常见问题

- **证书校验失败**　检查 `server_url` 的主机名是否与生成证书时的 `--host` 一致，并核对 CA 文件来源。
- **实例未上线**　先从数据库机访问登录页，再检查令牌文件权限、实例 ID 和目标库名。容器中的 `127.0.0.1` 指向容器自身。
- **线程 CPU 无法归属**　检查 `thread_mapping`、目标 PID 和 `/proc` 可见性。容器部署请核对 [PID 命名空间](deploy/README.md#宿主-mysql-与容器-mysql-的差异)。

## 更新前端

修改 [Vue 源码](web/src/) 后，在仓库根目录执行以下命令，再重新构建 Server 或镜像。提交前同步检查[内嵌资源](internal/server/webdist/)的变更。

```bash
npm --prefix web ci
npm --prefix web run build
```
