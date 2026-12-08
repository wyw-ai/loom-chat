# Chat 的消息事件与订阅

本文是首版字段契约提案。当前仓库以设计文档为交付状态，以下类型名、序列化字段和通知方法名供实现与联调使用。范围为消息创建、在线通知与历史补读；单聊、群聊和对已有消息的回复共用同一事件。发送与访问权的语义见[聊天规范](README.md)。

[v1 JSON Schema](message-events.v1.schema.json) 提供三个独立校验入口。内部事件用 `#/$defs/MessageCreated`，公开 RPC 通知用 `#/$defs/MessageAvailable`，单条读取和历史数组项用 `#/$defs/Message`。根 Schema 接受这三种形状。按 JSON Schema 2020-12 校验，并启用 `date-time` 格式断言以检查日历日期与时刻。兼容的选填扩展字段允许保留。

## 谁发布，谁监听

| 生产方与触发点 | 发布位置和类型 | 消费方、选择条件及效果 |
| --- | --- | --- |
| Chat 消息写入模块。发送者已绑定 Actor、目的 Scope 已解析且有发言权，消息首次成功写入 | Chat 自己的 Core 事件存储，`message.created`。在同一事务写消息、分配 Scope 内位置、记录事件和 outbox | Chat 内置在线连接管理模块消费本部署的 `message.created`，按 Scope 找到订阅连接，逐个复核该连接绑定 Actor 此刻的读取权，再发消息可用通知。可选、获授权的宿主内插件也可独立订阅。 |
| Chat 连接管理模块。准备通知一条已提交且当下可见的消息 | Chat 的公开 RPC 连接，通知 `chat.message.available` | 普通客户端根据 `scope_id` 与 `message_id` 定位已授权的消息；需要连续历史时根据 `position` 补读。一个事件可以匹配零个或多个连接。 |
| Core 传输适配器。读到 Chat 已提交的待发记录 | Redis 模式下仅向 Chat 配置的 Stream 写入字段 `event_id`。SQLite 本地模式直接领取本部署 outbox 中的事件引用 | 宿主内每个持久订阅按事件 ID 回库取事件。分发进度属于该订阅。传输回执由 Core 用于确认与重试。 |

创建私聊 Scope、建群或变更成员首先是 Chat 的领域写入；本期消息通知链路在消息提交时才发出 `message.created`。权限在权威状态上复查，因而撤权立即影响随后的历史读取和待推送消息。连接上下线、调用失败、读取历史与客户端业务处理均没有必发的 Chat 领域事件。

## 内部事件记录

| JSON 路径 | 类型 | 必填 | 含义 |
| --- | --- | --- | --- |
| `event_id` | string | 是 | 本 Chat 部署内稳定、非空的事件 ID。重投复用同一值。 |
| `type` | string | 是 | 固定为 `message.created`。 |
| `schema_version` | integer | 是 | 此版为 `1`。字段兼容扩充可添加选填项；不兼容变更需发布可区分的版本。 |
| `occurred_at` | string | 是 | Chat 为此次消息写入记录的 UTC 时间，RFC 3339 格式；历史排序使用 `position`。 |
| `payload` | object | 是 | 已提交消息的定位信息。 |
| `payload.scope_id` | string | 是 | Chat 内的历史地址，单聊和群聊均使用非空稳定 ID。 |
| `payload.message_id` | string | 是 | Chat 部署内唯一、非空的消息 ID，同时用于单条读取和识别重复通知。 |
| `payload.position` | integer | 是 | 范围为 1 至 9007199254740991，两端均可取，便于 JSON 客户端精确比较。作用域为单个 Scope，按提交顺序递增；按已读位置排他补读，允许位置数值存在间隔。 |

以下三个示例描述同一次写入。事件正文只保存引用。原文、作者和回复关系由消息记录持有，查询时按权限返回。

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

发布者对初次发言、回复、群聊执行同一写入规则。调用方提供幂等键时，按已绑定的作者、规范化目的地和键判定重试。相同请求在响应丢失后返回原消息 ID、保留原位置与事件；同键异参返回冲突。省略键的两次发送可以产生不同消息。发送者在写事务成功后即可取得消息 ID，包括接收者离线、插件数及外部订阅数均为零的情况。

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

**版本对照。** 早期 Loom 内 Chat 模块的接口草稿采用 `stream/update` 通知、`message.created` 类别、完整的 `data.message`，历史补读锚点为 `afterMessageId`。本页为独立 Chat 提议消息引用通知和 Scope 内数值位置。客户端按协商的协议版本解码；旧绑定是否保留，仍按[规范的兼容性评审](README.md#规范怎样演进)逐项决定。

单条读取输入为必填 `scope_id`、`message_id`（非空 string）。历史分页输入为必填 `scope_id`、可选 `after_position`（非负 integer，初次为 0）及可选 `limit`（正 integer）；返回 `messages`（按位置升序的消息数组）和 `has_more`（boolean）。两种入口均验证目标 Scope 的读取权，单条读取还须验证消息归属。以下为单条结果，也是数组中每项的形状。

```json
{
  "scope_id": "scope_d27",
  "message_id": "msg_842",
  "position": 18,
  "author_actor_id": "actor_b",
  "content": "文件已经收到。",
  "created_at": "2026-12-08T13:05:00Z",
  "reply_to_message_id": "msg_836"
}
```

| 消息字段 | 类型与必填性 | 含义 |
| --- | --- | --- |
| `scope_id`、`message_id`、`position` | 必填；类型同事件 `payload` | 取消息所属 Scope、稳定标识及历史位置。分页和单条查询保持一致。 |
| `author_actor_id` | 必填 string | 写入时由服务从绑定身份取得的 Actor ID。 |
| `content` | 必填 JSON value | 消息的原始内容。普通文本以 JSON string 返回；其他内容格式按 Chat 消息内容协议解释。 |
| `created_at` | 必填 string | Chat 保存该消息的 UTC 时间，RFC 3339。 |
| `reply_to_message_id` | 可选 string | 回复时为同一 Scope 中被引用消息的 ID；普通发言省略。依此字段可按权限取回原消息。 |

## 恢复与联调判据

1. **同一消息被重复分发。** 事务提交后、发布前退出，重启按原 `event_id` 分发。消费提交后丢失传输 ACK，Core 恢复该订阅的处理进度。网络写入与数据库确认分别完成，在线连接可遇到重复、乱序或漏通知；客户端用 `message_id` 去重。
2. **通知与历史交错。** 客户端建立订阅后，从该 Scope 最后已连续补读的位置翻页，合并期间到达的通知。收到位置 18 的通知时，若最后一次已读到 15，就从 15 补读；按返回顺序处理并推进历史游标。单条通知的位置不能直接当作连续读完的位置。新单聊可在重连时通过枚举有权读取的 Scope 发现。
3. **提交后权限变化。** 在一条群消息提交后、推送前撤销成员的读取权，仍在线的该成员也收不到消息可用通知，查询原文同样受限。其余仍获准的连接按各自订阅独立接收。
4. **离线与多连接。** 在零插件、零外部订阅者状态下向离线 Actor 发第一条单聊；对方重连后可枚举 Scope、查到同一消息 ID、回复。对同一群打开两个在线的已授权订阅连接，两者都可收到同一消息的可用通知；若位于不同网关，Chat 的分发须覆盖持有这些连接的网关。
