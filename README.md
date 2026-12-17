# Loom Chat

Loom Chat 的目标是独立提供单聊与群聊。一个 Actor 可以给另一个 Actor 发消息，也可以向群发言。Scope 标识这段历史，连接关闭后仍可按权限补读。

- [已确认的项目目标](docs/goal-shaping/current/loom-chat/design.md)
- [聊天语义与架构](docs/spec/README.md) · [主体身份与代发规则](docs/spec/README.md#identity)
- [消息、通知与重试](docs/spec/events.md) · [消息结构](docs/spec/message-events.v1.schema.json)
- [官方 OIApp 的 11 个 Action](docs/spec/reference/actions.md#actions) · [等待 Hansion 回复接口设计](docs/spec/reference/actions.md#hansion-reply)
- [首版验收用例](docs/goal-shaping/drafts/loom-chat/initial/design.md) · [联调判据](docs/spec/events.md#恢复与联调判据)

## 启动独立本机服务

Python 3.10 及以上，无需安装依赖。给受信接入服务和 Chat 配置相同的 `ONE_ISSUER` 和独立随机 `ONE_CHAT_TOKEN`，建议至少 32 个随机字符。执行 `python -B server.py --db data/chat.sqlite --port 7841`。仅监听 127.0.0.1，健康检查走 `GET /health`。用 `python -B -m unittest discover -s tests -v` 验证双向私聊、群权限、委托、并发、在线订阅和历史。

由父进程托管时可加 `--stop-on-stdin-eof` 并将标准输入接到父进程持有的管道。父进程关闭写端后，服务停止接收请求，唤醒订阅和分发线程，等各连接关闭数据库再退出。启动器应等待进程正常退出后再移动或清理数据库。默认启动方式不依赖标准输入。

**信任边界。** 此 Bearer 授权持有者为指定发行方证明身份。仅交给受信宿主，在宿主内根据已认证的账号、Agent 和授权产生请求。不可把该凭据交给浏览器、模型或普通用户，不可把本端口直接代理到外网。每个受信请求都带 `Authorization: Bearer <token>` 和 `X-Loom-Actor`，后者为完整 ActorRef 的 UTF-8 JSON 经无填充 base64url 编码。署名与实际调用者独立保存。

接入第二个受信发行方时，可设置 `LOOM_CHAT_ISSUERS_JSON` 为 `{"peer.test":"PEER_CHAT_TOKEN"}`，再通过独立的环境变量 `PEER_CHAT_TOKEN` 注入该接入方的凭据。也可用这份映射列出全部发行方，省略原来的一对变量。启动时拒绝重复发行方、凭据重复或缺失。每份凭据只能证明一个发行方的主体，同名但发行方不同的参与者有独立读写权。不同发行方可以互相发消息或按范围授权代发，撤销后旧委托修订不能复用。

1. 用 `POST /api/action/{name}` 调用[十一项接口](docs/spec/reference/actions.md#actions)。请求体为参数对象，直接返回结果。建群、邀请和发送可带 `Idempotency-Key`。群权限为 `read`、`send`、`invite`、`remove`、`manage` 数组，修订为整数。成员退出后重加仍递增。列表返回 `scopes` 和 `next_cursor`，群成员在 `members[].actor`。拒绝读取与找不到消息均返回 404。
2. 沿 `GET /api/stream` 订阅 SSE，可选 `scope_id`。收到 `chat.message.available` 后查原消息。断线后从每个聊天最近连续位置补读，零订阅者也可发送。回执丢失时 `POST /api/receipts` 以原地址和 `idempotency_key` 只查已提交的位置。查不到不得推断在途操作一定失败。
3. 作者可用 `POST /api/delegations/authorize` 指定 `caller`、`scope_id`、`active`、`expected_revision`，首次用 0。以后按修订撤销。用 `POST /api/delegations/get` 按 `ref` 查询。实际调用人代发时附 `X-Loom-Delegation`，内容为本次获准的 `{ref,revision}`，编码同身份头。委托不赋予补读权。

SQLite 事务同时提交消息、位置、幂等结果和 `message.created` 事件。常驻连接按事件位置读取增量。接收者需要断线续投时，可在 SSE 地址加 `subscription`，按[持久订阅约定](docs/spec/events.md#durable)核对本次连接代次、事件 ID 和确认结果。普通 SSE 客户端可以继续只用实时通知与补读。

## 在服务进程内使用 Loom Core

同级目录需要有 loom-core。以下命令在 Windows 构建动态库并给一份新数据库启动服务。Linux 产物为 `libloom_chat_core.so`。也可以用 `--core-library` 指定受信安装路径。构建依赖 Rust，对外 HTTP 协议与独立 SQLite 服务相同。

```powershell
cargo build --locked --release --manifest-path native/Cargo.toml
$env:LOOM_CHAT_CORE_LIBRARY = (Resolve-Path native/target/release/loom_chat_core.dll).Path
python -B server.py --db data/chat-core.sqlite --port 7841
```

启用后，Chat 的各个请求通过进程内的 Rust 库访问同一个 SQLite 库。写入事务调用 `Journal::append`，分发线程按未发布索引每批最多领取 64 条，核对事件，在一个事务中提交 Core 发布状态和可投递位置。分发线程异常时健康检查返回 503。未指定动态库时默认使用纯 Python 的本地 SQLite 路径。新库首次打开会固定存储模式。此前没有 `chat_runtime` 表的旧库应先停止旧进程，再用选定模式启动，原有历史仍可补读。两个模式的进程不能混写同一库。

运行 `python -B -m unittest discover -s tests -v`，可用 `CHAT_TEST_CORE` 指向构建好的动态库以加跑两进程接力、跨发行方并发、事务中断和分发前退出。若同级 One 和 RA 已有调试版，另可运行 `python -B tests/one_stack.py --core-library $env:LOOM_CHAT_CORE_LIBRARY`。这个用例在隔离环境检查同名异发行方、Chat 确认丢失、两个服务依次重启以及唯一一次私人 RA 回合。模型由测试脚本提供，使用的 Chat、One 和 RA 均为实际服务。

## 通过 OIC 发布 Chat

在同机加载 [loom-chat OIApp](oiapp/app.yaml)，每个实例和 Service 对应一个接收身份。仅向该身份授权的消费者开放相应成员和事件。`CHAT_READ` 是 OIS 访问此 Service 的专用凭据变量名。`chat.token` 文件只含本机 Chat 服务的 `ONE_CHAT_TOKEN`，应由管理员创建并限制访问。两份凭据分别管理，避免在工具或事件里传递。

```yaml
app_config:
  loom-chat:
    operator: consumer:chat:CHAT_READ
    actor: {issuer: chat.local, subject: alice}
    deployment: demo
    view_id: personal
    port: 7841
    token_file: /srv/loom/secrets/chat.token
    db: /srv/loom/coverage.sqlite
    reconcile_ms: 5000
```

适配器通过独立 HTTP 服务执行全部 11 个 Action。接收身份来自部署配置，接口参数不能修改它。SSE 新消息提示触发补读，连接正常时也会周期核查所有可读 Scope。首次启动从位置 0 补读可见历史。每条消息只发布 `scope_id`、`message_id` 和 `position`。OIS 确认 `message_received` 后才推进该 Scope 的位置，再核对消息授权并向 Chat 确认对应通知。重连后先复查读取权，再沿用原事件号补送。独立状态库的 `coverage` 表记录位置、最后成功核对时间与未补齐的缺口。进程接手须沿用原部署、视图、接收者、管理身份和覆盖库，部署目录内相同视图的 `.owner` 文件防止两个 Worker 同时接手。

本仓库 [OIApp 测试](tests/test_oiapp.py)覆盖十一项操作、未经授权的访问和发布回执丢失后重启。与规则引擎、Code Mode 及 One 的[端到端联验](https://github.com/wyw-ai/loom-oi/blob/main/apps/rule-engine/README.md)在临时目录运行，不需要外部模型。双进程验收只覆盖同机、同一权威数据库的接手。独立部署的事件复制、网络分区后的写入权裁决和 Redis 网关仍需单独验证。
