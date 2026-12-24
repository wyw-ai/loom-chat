# Chat 的消息事件与订阅

以下是首版字段契约草案。现有[测试宿主](../../README.md)只能验证部分收发路径。范围为消息创建、在线通知与历史补读；单聊、群聊和对已有消息的回复共用同一事件。发送与访问权的语义见[聊天规范](README.md)。

[v1 JSON Schema](message-events.v1.schema.json) 提供三个独立校验入口。内部事件用 `#/$defs/MessageCreated`，公开 RPC 通知用 `#/$defs/MessageAvailable`，单条读取和历史数组项用 `#/$defs/Message`。根 Schema 接受这三种形状。按 JSON Schema 2020-12 校验，并启用 `date-time` 格式断言以检查日历日期与时刻。`#/$defs/ActorRef` 与 [Core 身份 Schema](https://github.com/wyw-ai/loom-core/blob/main/docs/spec/identity.v1.schema.json)同形，供独立部署离线校验。公开消息和可用通知采用下列字段白名单，不附加内部调用身份或委托证明。

## 谁发布，谁监听

| 生产方与触发点 | 发布位置和类型 | 消费方、选择条件及效果 |
| --- | --- | --- |
| Chat 消息写入模块。发送者已绑定 Actor、目的 Scope 已解析且有发言权，消息首次成功写入 | Chat 自己的 Core 事件存储，`message.created`。在同一事务写消息、分配 Scope 内位置、记录事件和 outbox | Chat 内置在线连接管理模块消费本部署的 `message.created`，按 Scope 找到订阅连接，逐个复核该连接绑定 Actor 此刻的读取权，再发消息可用通知。可选、获授权的宿主内插件也可独立订阅。 |
| Chat 连接管理模块。准备通知一条已提交且当下可见的消息 | Chat 的公开 RPC 连接，通知 `chat.message.available` | 普通客户端根据 `scope_id` 与 `message_id` 定位已授权的消息；需要连续历史时根据 `position` 补读。一个事件可以匹配零个或多个连接。 |
| Core 传输适配器。读到 Chat 已提交的待发记录 | 仅向同环境共享的 Core 事件 Stream 写入字段 `event_id`。不写入正文、身份或委托 | 宿主内每个持久订阅按事件 ID 回库取事件。分发进度属于该订阅。传输回执由 Core 用于确认与重试。 |

创建私聊 Scope、建群或变更成员首先是 Chat 的领域写入；本期消息通知链路在消息提交时才发出 `message.created`。权限在权威状态上复查，因而撤权立即影响随后的历史读取和待推送消息。连接上下线、调用失败、读取历史与客户端业务处理均没有必发的 Chat 领域事件。

## 内部事件记录

| JSON 路径 | 类型 | 必填 | 含义 |
| --- | --- | --- | --- |
| `event_id` | string | 是 | 本 Chat 部署内稳定、非空的事件 ID。重投复用同一值。 |
| `type` | string | 是 | 固定为 `message.created`。 |
| `schema_version` | integer | 是 | 此版为 `1`，只描述内部的消息创建事件。 |
| `occurred_at` | string | 是 | Chat 为此次消息写入记录的 UTC 时间，RFC 3339 格式；历史排序使用 `position`。 |
| `payload` | object | 是 | 已提交消息的定位信息。 |
| `payload.scope_id` | string | 是 | Chat 内的历史地址，单聊和群聊均使用非空稳定 ID。 |
| `payload.message_id` | string | 是 | Chat 部署内唯一、非空的消息 ID，同时用于单条读取和识别重复通知。 |
| `payload.position` | integer | 是 | 范围为 1 至 9007199254740991，两端均可取，便于 JSON 客户端精确比较。作用域为单个 Scope，按提交顺序递增；按已读位置排他补读，允许位置数值存在间隔。 |

<a id="send-key"></a>
### 写入幂等

首次发言和回复遵守同一规则。先按[主体身份与代发](README.md#identity)判权。客户端可省略幂等键，两次发送可各自产生消息。带键时按**实际调用者的完整 ActorRef、规范化目的地、客户端幂等键**识别一次发送。单聊目的地取接收方的完整引用，群聊取目标 Scope。首次请求固定作者、委托引用及修订（如有）、内容、回复关系与提及列表。

同键同请求在当前有权查回时返回原消息 ID 和位置，不再提交消息或事件。同一调用者沿用原键改署名、委托或参数时拒绝。两个程序即使都代表同一作者，也不能凭同一个键取得对方的结果。切换程序后是否接续同一业务意图由接入方核实，Chat 不按内容或署名猜测。

以下三个示例描述同一次写入。事件只保存引用。原文、作者和回复关系由消息记录持有，查询时按权限返回。完成写入即可返回 ID，接收者离线、插件和外部订阅者均为零时同样成立。

```json
{
  "event_id": "evt_894",
  "type": "message.created",
  "schema_version": 1,
  "occurred_at": "2026-12-08T13:05:00Z",
  "payload": {
    "scope_id": "scope_d27",
    "message_id": "msg_842",
    "position": 18
  }
}
```

本次写入产生的是 Chat 部署内的事件。只有共用该事件存储的消费者才能凭 `event_id` 取回事件。普通客户端收到的通知参数只含以下三个定位字段。

## 公开 RPC 通知与历史

连接通过已绑定 Actor 的身份订阅。可指定 `scope_id`（非空 string）只观察一处；本期建议也支持省略该字段以观察此 Actor 当前有权读取的 Scope，后者可覆盖连接建立后才出现的单聊。订阅与推送时分别判权；连接管理模块在写数据库事务外发送，每次发送前复核访问权。客户端未获授权时，消息 ID、Scope、历史位置与正文都应对它不可见。外部客户端仅经 Chat 公开协议访问这些数据。

```json
{
  "jsonrpc": "2.0",
  "method": "chat.message.available",
  "params": {
    "scope_id": "scope_d27",
    "message_id": "msg_842",
    "position": 18
  }
}
```

此通知的 `jsonrpc` 和 `method` 为必填字符串，取值如上；`params` 中三个字段均必填，类型和值逐一取自该事件的 `payload`。通知没有请求 ID。连接写入或任何消费方的 ACK 均不参与发送请求的提交。Chat 的独立订阅者不读取宿主私有 Stream。

单条读取输入为必填 `scope_id`、`message_id`（非空 string）。历史分页输入为必填 `scope_id`、可选 `after_position`（非负 integer，初次为 0）及可选 `limit`（正 integer）；返回 `messages`（按位置升序的消息数组）和 `has_more`（boolean）。两种入口均验证目标 Scope 的读取权，单条读取还须验证消息归属。以下为单条结果，也是数组中每项的形状。

```json
{
  "scope_id": "scope_d27",
  "message_id": "msg_842",
  "position": 18,
  "author": { "issuer": "chat.local", "subject": "actor_b" },
  "content": "文件已经收到。",
  "created_at": "2026-12-08T13:05:00Z",
  "reply_to_message_id": "msg_836"
}
```

| 消息字段 | 类型与必填性 | 含义 |
| --- | --- | --- |
| `scope_id`、`message_id`、`position` | 必填；类型同事件 `payload` | 取消息所属 Scope、稳定标识及历史位置。分页和单条查询保持一致。 |
| `author` | 必填 `ActorRef` | 写入时核实的对外署名，包含 `issuer`、`subject`。只由服务生成。 |
| `content` | 必填 JSON value | 消息的原始内容。普通文本以 JSON string 返回；其他内容格式按 Chat 消息内容协议解释。 |
| `created_at` | 必填 string | Chat 保存该消息的 UTC 时间，RFC 3339。 |
| `reply_to_message_id` | 可选 string | 回复时为同一 Scope 中被引用消息的 ID；普通发言省略。依此字段可按权限取回原消息。 |
| `mentions` | 可选 `ActorRef[]` | 群消息明确提及的成员，单条读取和历史返回提交时的同一列表。 |

<a id="mentions"></a>
### 在群里明确提及成员

发送时省略 `mentions` 表示未点名。提供时须为非空、无重复的完整身份列表。Chat 在首次提交事务中核实目的地是群，且每项都是发送者可见的当前成员。传入私聊、无效对象或同一幂等键改提及列表都拒绝整笔写入，不泄露不可见的成员。改名或退群不重写历史提及。读取、推送仍按当前权限核验。

正文里的“@Hansion”或一段带 `mentions` 的 JSON 仅算内容。提及不会给成员增加读权，也不另开私聊或触发定向投递。内部事件和公开通知仍只带三个定位字段，接入方读回消息后按接收 Actor 判定是否点到自己。

<a id="resolve-message"></a>
### 只有消息 ID 时如何定位

公开协议须支持按本部署唯一的 `message_id` 解析可读的消息引用。Chat 先核验当前读取权，仅返回获准的 `scope_id`、`message_id` 和 `position`。不存在或不可见时都不透露归属。已有可信引用的客户端可以直接走上述双字段读取。两种情况下，实际读取和引用回复时都要重新核权。[官方 OIApp](reference/actions.md#actions)在内部完成定位，换机后也能凭原 ID 回查。

<a id="durable"></a>
## 持久订阅与接手

1. `GET /api/stream?subscription=music` 使用一个由接收者选定的稳定名称，最多 128 个字符。限定群时再传 `scope_id`。订阅按完整 Actor、范围和名称隔离。首次连接从登记时的消息末尾开始，已有历史另行补读。省略名称时仍是普通实时流。
2. 服务在响应头 `X-Loom-Generation` 返回本次连接的代次。每次最多投递一条未确认通知。SSE 的 `id` 是稳定的事件 ID，`data` 中的定位参数仍只有三个。客户端先持久受理或沿历史补齐，再用原主体向 `POST /api/stream/ack` 提交 `{"subscription":"music","generation":"原响应头","event_id":"原事件号"}`。限定范围的请求还须带原 `scope_id`。
3. 成功响应带有同一 `event_id` 和 `acknowledged=true`。同代次重复确认最近一条已确认事件可取回成功，不能跳过在途事件。一次确认只表示该订阅已受理此次通知。Chat 不据此宣称收件人已经阅读、外部任务已经执行或有人履约。
4. 在同一权威库重连时沿用原名和范围。新连接替换原代次，原连接确认会得到 409，尚未确认的事件保留原号。连接在线且超过十五秒仍未确认时也会重投。订阅、推送和确认均复查当前读取权限。无权读取的群订阅会被拒绝或断开，全范围订阅跳过已不可见的消息。同步发生的网络写入可能与撤权或接手交错，接收方仍须按 ID 去重并按当前权限查原文。
5. `subscriptions` 保存每个订阅的已处理位置、在途事件号、上次确认和当前代次。`chat_runtime.ready` 只控制本部署可供分发的位置。同一 PostgreSQL 数据库上的多个网关均可接管，只有当前代次可以确认。服务启动按未发布索引恢复，无需扫描全部历史。

## 恢复与联调判据

1. **同一消息被重复分发。** 事务提交后、发布前退出，重启按原 `event_id` 分发。消费提交后丢失传输 ACK，Core 恢复该订阅的处理进度。网络写入与数据库确认分别完成，在线连接可遇到重复、乱序或漏通知；客户端用 `message_id` 去重。
2. **通知与历史交错。** 客户端建立订阅后，从该 Scope 最后已连续补读的位置翻页，合并期间到达的通知。收到位置 18 的通知时，若最后一次已读到 15，就从 15 补读；按返回顺序处理并推进历史游标。单条通知的位置不能直接当作连续读完的位置。新单聊可在重连时通过枚举有权读取的 Scope 发现。
3. **提交后权限变化。** 在一条群消息提交后、推送前撤销成员的读取权，仍在线的该成员也收不到消息可用通知，查询原文同样受限。其余仍获准的连接按各自订阅独立接收。
4. **离线与多连接。** 在零插件、零外部订阅者状态下向离线 Actor 发第一条单聊；对方重连后可枚举 Scope、查到同一消息 ID、回复。对同一群打开两个在线的已授权订阅连接，两者都可收到同一消息的可用通知；若位于不同网关，Chat 的分发须覆盖持有这些连接的网关。
5. **代发与重试。** 两个实际调用者代表同一作者发言，先各自重试，再撤销其中一项授权。按[写入幂等](#send-key)和[授权修订](README.md#identity)核对消息数、署名和审计记录。换连接、重建委托和重复通知都不能让失效请求重新生效。
6. **在线漏末条。** 连接持续在线，只丢最后一条通知，之后没人发言。[适配器](reference/actions.md#reconcile)按覆盖期限补读取得同一消息。另测新单聊的首次通知丢失，以及补读前撤权。前者可从聊天列表发现，后者不能补出原文。

## PostgreSQL 与共享 Redis

- 同一部署使用一个专用库。发言和成员、委托变更锁定目标 Scope 并复查授权。私聊双方同时首次发言由唯一关系约束收敛为一个 Scope。更新订阅时锁住该订阅行，接手后旧代次的 ACK 失效。
- 在消息事务末尾更新 `chat_runtime.ready` 取得全局序号，写入 `events` 与 `core_events(ns='chat')`。此序号按提交顺序可见，事务回滚也撤回序号。Scope 的 `position` 单独递增。`core_events.seq` 仅用于待发排序。发送成功表示已提交到 PG。
- 发布者通过 PostgreSQL 会话锁选出。按未发布索引每批最多 64 个 ID 发往 `LOOM_REDIS_STREAM`，收到 Redis 回执再标为已发布。网络 I/O 不占用写事务。发布后崩溃可重复发送同一 ID。其他实例在锁释放后接管。Redis 不可写时保留待发状态并自动重试。
- 各网关通过 XREAD 收到提示，按 ID 回本部署 Journal 验证，忽略其他宿主的事件。连接在本地唤醒后按 PG 增量查询并复核可见性。Redis 重连、流清理或漏掉提示时也会周期复查。端到端确认以 PG 订阅游标和 OIS 接收回执为准。
- 与 RA 共用 Stream 只共享事件引用的传输。OIS 的跨宿主链路另有签名及授权，Chat 适配器通过 OIC 发布 `message_received`。其他应用按权限调用 Chat 获取正文。
