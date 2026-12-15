# 从 OI 使用 Loom Chat

官方 [loom-chat OIApp](../../../oiapp/app.yaml) 通过本机 HTTP 服务使用 Chat。实例绑定单一身份和接收视图。OIS 按 Service 控制可调用的成员，Chat 依[当前身份与委托](../README.md#identity)核实每次实际操作。工具参数只表达要做的事。作者、实际调用者和委托依据取自可信上下文。实例用本人权限调用，代发由 HTTP 服务办理。[运行说明](../../../README.md)

<a id="actions"></a>
## 11 个 Action

`?` 表示可省略。所有消息和 Scope 都在选定的 Chat 部署内寻址。`peer`、`to`、`actor` 以及 `members`、`mentions` 中的每一项均用完整的 `ActorRef`。展示名只供查找，调用时按 `issuer` 和 `subject` 精确核对。

| Action | 用途和可核验结果 |
| --- | --- |
| `list_scopes(query?, cursor?, limit?)` | 分页列出当前可见的单聊与群，可按名称或参与者检索。返回 Scope 摘要和下一页游标。 |
| `get_scope(scope_id)` | 取得类型、名称、可见成员、自己的有效权限，以及获准查看的成员权限与修订。 |
| `open_dm(peer)` | 双方按完整身份的无序对取得或创建唯一私聊，返回 `scope_id`。不产生消息。 |
| `send_message(content, to?, scope_id?, reply_to?, mentions?, idempotency_key?)` | 发给对方、发到指定聊天或引用原消息。群内可[提及成员](../events.md#mentions)。提交后返回 `scope_id`、`message_id`、`position`。 |
| `get_message(message_id)` | 读取[消息原文](../events.md#resolve-message)，包括作者、所属 Scope、位置、时间和可选的回复引用、提及列表。 |
| `read_history(scope_id, after?, limit?)` | 按位置升序返回 `messages` 和 `has_more`。`after` 映射到 RPC 的 `after_position`，默认 0，排除该位置。 |
| `create_group(title, members?)` | 建群并登记获准的初始成员，返回新 Scope 和成员状态。同名同成员的群各有独立历史。 |
| `invite_member(scope_id, actor)` | 将指定身份加入群，返回成员状态与修订。 |
| `remove_member(scope_id, actor)` | 移除指定群成员，返回变更结果。后续读写和推送立即复核成员资格。 |
| `set_member_permissions(scope_id, actor, permissions, expected_revision)` | 以该成员的当前修订为前提设置群内权限，返回新修订。冲突后先重读成员状态。 |
| `leave_group(scope_id)` | 当前身份退出群，返回本人离群结果，其他成员的历史保留。 |

**寻址和重试。** `content` 是 JSON 值，文本直接传字符串。`to`、`scope_id`、`reply_to` 至少提供一项。单聊可直接指定 `to`，无需先打开会话。`reply_to` 取同一 Scope 的可读消息 ID，写入 `reply_to_message_id`。仅给消息 ID 时由适配器[按权限定位](../events.md#resolve-message)。同时给出的地址必须指向同一聊天，在校验通过前不另建私聊。需要安全重试时沿用[同一调用者、规范化目的地和幂等键](../events.md#send-key)。发送成功只证明消息已提交。

**群权限。** 成员管理只适用于群。Chat 在提交时分别检查邀请、移除、修改权限和本人退出所需资格，禁止授予超出可管理范围的权限。权限修订针对该 Scope 下的成员，移除后重新加入也不能沿用旧修订覆盖新状态。群内授权和身份代发权分别维护。

<a id="reconcile"></a>
## 从 Chat 通知到 OI 事件

1. 适配器以获准的接收身份订阅 [`chat.message.available`](../events.md)，只收到三个定位字段。连接恢复时重新订阅，枚举有权访问的 Scope 并逐一补读。订阅、重试和进度恢复由适配器自动处理。
2. 按部署、接收视图、接收 Actor 和 Scope 隔离历史进度。从上次连续处理的位置分页，按返回顺序处理，位置数字允许跳号。单条查询、模型主动回看和通知中的最大位置都不能替代补读进度。
3. 适配器从当前获准的消息核对 `author`、`reply_to_message_id`、`mentions` 和内容，经 OIC 向 OIS 上报该接收视图可见的消息事实，附获准内容或可读取引用。示例将 App 发布为 Service `chat`，其 Event 成员为 `chat.message_received`。对同一接收视图与身份，按部署、Scope 和原消息 ID 去重。只有整页已可靠交接或留下可恢复的待办后才推进位置。重试前重新核权，撤权后停止转发受限内容。
4. 接入方对同一接收身份和消息范围选定一条自动投递路径。已能直达事项的消息可沿原绑定交付，需要筛选时交给[规则引擎](https://github.com/wyw-ai/loom-oi/blob/main/docs/spec/reference/rule-engine.md#actions)。规则、Code Mode 程序、等待进度和 Session 归各自的接入方。Chat 消息没有这些业务字段。

**在线也核对历史。** 适配器为每个接收视图持久记录承诺覆盖的 Scope、最迟核对间隔、上次成功补到页尾的时间与位置。即使没有通知，也要在期限内从连续位置执行 `read_history` 至 `has_more=false`。覆盖新聊天时还要定期用 `list_scopes` 翻完可见范围。失败、撤权或超期标明缺口，不能推进未读位置。活动中的等待可由接入方在复查前直接补读，并按同一来源消息归并。无法核对时不据此断定对方没有回复。

<a id="hansion-reply"></a>
## 联调验收 · 等 Hansion 回复接口设计

在测试群 `scope-api` 中，Jev 的身份是 `{"issuer":"one.canfuu","subject":"jev"}`，Hansion 的身份是 `{"issuer":"chat.local","subject":"hansion"}`。表中 ID 和位置代表服务提交后的示例回执。

| 动作 | 应观察到的结果 |
| --- | --- |
| Jev 调用 `send_message(content="接口的游标用哪个字段？", scope_id="scope-api", idempotency_key="ask-api")`，丢失响应后原样重试 | 只有一条 `msg-api`，位置 15。接收端已连续处理到此处，随后断线。 |
| Hansion 先发“晚上一起玩？”，随后调用 `send_message(content="用 next_cursor，末页为空。", reply_to="msg-api")` | 同群有 `msg-other` 和 `msg-reply`，位置分别为 16 和 18。仅后者带有指向 `msg-api` 的回复引用。 |
| 重连时先重复收到位置 18 的通知，按 `read_history(scope_id="scope-api", after=15, limit=1)` 补读，随后从 16 继续 | 两页依次得到 16、18，不漏无关消息。接收端能核对作者和回复引用，重投沿用相同的来源标识。换连接仍可用 `get_message("msg-reply")` 回查原文。 |
| 另测在补读之前撤销接收方读取权，或把另一群地址和 `reply_to="msg-api"` 一起提交 | 前者无法回查或上报消息正文，后者拒绝写入。原消息与合法回复保留。 |
| 保持在线，只丢位置 18 的通知，之后不再发言。补读后再交付原通知 | 到约定核对期限，适配器已从历史上报 18。迟到通知仍指同一消息。换成暂时无法读原文时可见缺口。 |
| 群中两位同名 Hansion。Jev 按 `get_scope` 选定其中一位，发群消息并给出 `mentions=[{"issuer":"chat.local","subject":"hansion"}]` | 有权的成员都能读到群消息，只有指定身份被提及。按“仅明确点名”接入时只该身份命中。仅正文写 @、改用同名另一人、同键改提及对象分别验证不命中、按实际身份命中、拒绝改写。 |
| Hansion 以语音或截图引用 `msg-api` | 内容可带来源允许的材料引用。原回复及提及关系按消息返回。能读消息不自动取得原件权限，转写、识字和理解归获准的接入方。 |

用普通客户端即可验证上述聊天历史与权限。联调时再按 [One 验收](https://github.com/wyw-ai/loom-one/blob/main/docs/architecture/event-integration.md#hansion-reply)检查无关来信、同名作者、取消等待和重复通知对后续行动的影响。
