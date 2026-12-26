# Loom Chat

Loom Chat 的目标是独立提供单聊与群聊。一个 Actor 可以给另一个 Actor 发消息，也可以向群发言。Scope 标识这段历史，连接关闭后仍可按权限补读。

- [主服务打包与 DevOps 更新](docs/spec/reference/server-build.md) · [多副本、事件接管与滚动验收](docs/spec/reference/server-build.md#replicas)
- [已确认的项目目标](docs/goal-shaping/current/loom-chat/design.md)
- [聊天语义与架构](docs/spec/README.md) · [主体身份与代发规则](docs/spec/README.md#identity)
- [消息、通知与重试](docs/spec/events.md) · [消息结构](docs/spec/message-events.v1.schema.json)
- [受信多身份网关](#gateway) · [官方 OIApp 的 11 个 Action](docs/spec/reference/actions.md#actions) · [等待 Hansion 回复接口设计](docs/spec/reference/actions.md#hansion-reply)
- [不显示引用也能继续交流](docs/spec/events.md#continuation) · [三人、两群和交错私聊](docs/spec/reference/actions.md#interleaved)
- [首版验收用例](docs/goal-shaping/drafts/loom-chat/initial/design.md) · [联调判据](docs/spec/events.md#恢复与联调判据)

## 启动独立本机服务

使用 Python 3.10 及以上，执行 `python -m pip install -r requirements.txt`。给受信接入服务和 Chat 配置相同的 `ONE_ISSUER` 和独立随机 `ONE_CHAT_TOKEN`，建议至少 32 个随机字符。

| 部署变量 | 配置 |
| --- | --- |
| `LOOM_DATABASE_URL` | Chat 专用 PostgreSQL 数据库的 URL。同一部署的各 Chat 副本共用一库。可与 RA、OIS 共用 PostgreSQL 实例，使用独立数据库和角色。 |
| `LOOM_EVENT_BUS` | `redis`。省略时也只用 Redis。 |
| `LOOM_REDIS_URL` | 与本环境 RA 使用同一个 Redis 实例和逻辑库，支持 `redis://` 和 `rediss://`。 |
| `LOOM_REDIS_STREAM` | 使用与 RA 一致的 Core 事件流名。不要填跨宿主签名信封流或 OIS 调用链路名。 |

执行 `python -B server.py --port 7841`，仅监听 127.0.0.1。`GET /health` 在发布或监听中断时返回 503，服务仍允许向 PostgreSQL 提交和补读。连接需支持会话级 advisory lock，可用直连或会话池。每个 HTTP 长连接占用一个 PostgreSQL 连接，部署时按并发订阅数量预留连接。

由父进程托管时可加 `--stop-on-stdin-eof` 并将标准输入接到父进程持有的管道。父进程关闭写端后，服务停止接收请求，唤醒订阅和分发线程，等各连接关闭数据库再退出。启动器应等待进程正常退出后再移动或清理数据库。默认启动方式不依赖标准输入。

**信任边界。** 此 Bearer 授权持有者为指定发行方证明身份。仅交给受信宿主，在宿主内根据已认证的账号、Agent 和授权产生请求。不可把该凭据交给浏览器、模型或普通用户，不可把本端口直接代理到外网。每个受信请求都带 `Authorization: Bearer <token>` 和 `X-Loom-Actor`，后者为完整 ActorRef 的 UTF-8 JSON 经无填充 base64url 编码。署名与实际调用者独立保存。

接入第二个受信发行方时，可设置 `LOOM_CHAT_ISSUERS_JSON` 为 `{"peer.test":"PEER_CHAT_TOKEN"}`，再通过独立的环境变量 `PEER_CHAT_TOKEN` 注入该接入方的凭据。也可用这份映射列出全部发行方，省略原来的一对变量。启动时拒绝重复发行方、凭据重复或缺失。每份凭据只能证明一个发行方的主体，同名但发行方不同的参与者有独立读写权。不同发行方可以互相发消息或按范围授权代发，撤销后旧委托修订不能复用。

1. 用 `POST /api/action/{name}` 调用[十一项接口](docs/spec/reference/actions.md#actions)。请求体为参数对象，直接返回结果。建群、邀请和发送可带 `Idempotency-Key`。群权限为 `read`、`send`、`invite`、`remove`、`manage` 数组，修订为整数。成员退出后重加仍递增。列表返回 `scopes` 和 `next_cursor`，群成员在 `members[].actor`。拒绝读取与找不到消息均返回 404。
2. 沿 `GET /api/stream` 订阅 SSE，可选 `scope_id`。收到 `chat.message.available` 后查原消息。断线后从每个聊天最近连续位置补读，零订阅者也可发送。回执丢失时 `POST /api/receipts` 以原地址和 `idempotency_key` 只查已提交的位置。查不到不得推断在途操作一定失败。
3. 作者可用 `POST /api/delegations/authorize` 指定 `caller`、`scope_id`、`active`、`expected_revision`，首次用 0。以后按修订撤销。用 `POST /api/delegations/get` 按 `ref` 查询。实际调用人代发时附 `X-Loom-Delegation`，内容为本次获准的 `{ref,revision}`，编码同身份头。委托不赋予补读权。

给 SSE 地址加 `subscription` 可按[持久订阅约定](docs/spec/events.md#durable)确认通知并跨副本接手。Redis 只传事件 ID，历史和未确认位置均从 PostgreSQL 恢复。

## 从旧部署迁移

1. 停止所有旧版 Chat 进程及收件适配器，备份 `chat.sqlite`、`coverage.sqlite` 和相关 WAL 等旁文件。给迁移进程配置 `LOOM_DATABASE_URL`，指向空的 Chat 专用库。迁移不依赖 Redis。
2. 运行 `python -B migrate.py --chat /path/chat.sqlite --coverage /path/coverage.sqlite`。从未部署过 OIApp 时省略 `--coverage`。脚本在副本上恢复 WAL，单事务导入历史、权限、幂等回执、订阅、视图绑定与补读位置。若目标已有业务数据则拒绝导入。检查输出的各表行数、`ready` 和 `pending`。
3. 核对后把原文件及旁文件移到运行目录外归档。保持接收身份、视图、管理身份与原来一致，切换所有进程。先验证历史、未确认通知和补读位置，再开放新写入。已发布的历史不会重新广播。新库开始写入后回退需先处理增量。后续用 PostgreSQL 备份覆盖 Chat 专库。

## 联验

配置隔离环境的 `LOOM_TEST_DATABASE_URL`（有建库权限）及 `LOOM_REDIS_URL`，执行 `python -B -m unittest discover -s tests -v`。每个测试创建临时数据库和独立 Stream，退出时清理。另有两项跨仓验收。

- 同级目录有 loom-core 并安装 Rust 时，执行 `python -B tests/core-host/check.py`。Rust Core 通过 RedisBus 领取真实 HTTP 发送产生的引用，核对 Journal 并 ACK，再向同一流写入无关引用。
- 同级 One、RA 有调试版时，执行 `python -B tests/one_stack.py`。RA 与 Chat 共用隔离 Redis 流，验证双发行方、重启、丢失确认及唯一的私人回合。模型使用本地测试替身。

<a id="gateway"></a>
## 接入多个独立身份

[受信多身份网关](docs/spec/reference/actions.md#gateway)与下方的个人适配器分别打包。让 RA 管理多个 Agent 时，先按上文启动本机 Chat，使用独立的发行方和 Chat 访问凭据。在有权访问 Chat 的同一宿主安装依赖，加载 [oiapp/gateway/app.yaml](oiapp/gateway/app.yaml)。为 RA 配置专用 OIS 消费凭据。示例中的 `CHAT_GATEWAY_KEY` 是该凭据所在的变量名，与 Chat 本机令牌分开。

```yaml
# OIS
instance_grants:
  - channel: chat-lab
    app: loom-chat-gateway
    actions: [bind_actor, unbind_actor, chat_as]
    events: [message_received]
    access: {credential_env: CHAT_GATEWAY_KEY}
# OIC
app_config:
  loom-chat-gateway:
    operator: consumer:<instance_ref>:CHAT_GATEWAY_KEY
    deployment: chat-main
    issuer: ra.local
    view_id: ra
    port: 7841
    token_file: /srv/loom/secrets/chat.token
    database_url_file: /srv/loom/secrets/chat.pg
    reconcile_ms: 500
```

将 `<instance_ref>` 换成 OIS 中该网关的实例引用。端口、发行方、令牌和数据库必须与该 Chat 部署一致。令牌和数据库文件均使用绝对路径，仅供受信宿主读取。接入视图键由部署、发行方、视图名构成，首次绑定的操作主体在重启时仍需一致。网关由一个进程维护多份逻辑视图，本地发送后立即核对进度，外部写入由周期核对发现。OIS 的事件授权覆盖该网关内所有接收身份的消息定位，只能交给受信宿主。操作者和两个 Agent 的命名、授权、唤醒决策、Session 与群聊之间的映射由 RA 插件管理。

## 通过 OIC 发布 Chat

在同机加载 [loom-chat OIApp](oiapp/app.yaml)，每个实例对应一个接收身份。仅向该身份授权的消费者开放相应成员和事件。`CHAT_READ` 是 OIS 访问此实例 的专用凭据变量名。`chat.token` 文件只含本机 Chat 服务的 `ONE_CHAT_TOKEN`，应由管理员创建并限制访问。两份凭据分别管理，避免在工具或事件里传递。

```yaml
app_config:
  loom-chat:
    operator: consumer:<instance_ref>:CHAT_READ
    actor: {issuer: chat.local, subject: alice}
    deployment: demo
    view_id: personal
    port: 7841
    token_file: /srv/loom/secrets/chat.token
    database_url_file: /srv/loom/secrets/chat.pg
    reconcile_ms: 5000
```

适配器通过独立 HTTP 服务执行全部 11 个 Action。接收身份来自部署配置，接口参数不能修改它。SSE 新消息提示触发补读，连接正常时也会周期核查所有可读 Scope。首次启动从位置 0 补读可见历史。每条消息只发布 `scope_id`、`message_id` 和 `position`。OIS 确认 `message_received` 后才推进该 Scope 的位置，再核对消息授权并向 Chat 确认对应通知。重连后先复查读取权，再沿用原事件号补送。PostgreSQL 的 `coverage` 表记录位置、最后成功核对时间与未补齐的缺口，`operators` 表持久保存管理身份绑定。部署时把连接地址写入仅运行身份可读的绝对路径文件，使用真实实例引用替换示例中的 `<instance_ref>`。Worker 用会话锁独占同一部署、视图与身份组合，锁连接断开即停止，接替者沿用原状态。DevOps 托管版额外读取 `redis_url_file` 和 `redis_stream`，详见[官方部署说明](https://github.com/wyw-ai/loom-devops-use/blob/main/docs/official-services.md)。

[OIApp 测试](tests/test_oiapp.py)覆盖十一项操作、权限、独占接管和丢失回执后的重启。与规则引擎、Code Mode 及 One 的[端到端联验](https://github.com/wyw-ai/loom-oi/blob/main/apps/rule-engine/README.md)使用隔离库，无需外部模型。
