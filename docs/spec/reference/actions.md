# 从 OI 使用 Loom Chat

官方 [loom-chat OIApp](../../../oiapp/app.yaml) 通过本机 HTTP 服务使用 Chat。实例绑定单一身份和接收视图。OIS 按实例授权控制可调用的成员，Chat 依[当前身份与委托](../README.md#identity)核实每次实际操作。工具参数只表达要做的事。作者、实际调用者和委托依据取自可信上下文。实例用本人权限调用，代发由 HTTP 服务办理。[运行说明](../../../README.md)

<a id="actions"></a>
## 11 个 Action

`?` 表示可省略。所有消息和 Scope 都在选定的 Chat 部署内寻址。`peer`、`to`、`actor` 以及 `members`、`mentions` 中的每一项均用完整的 `ActorRef`。展示名只供查找，调用时按 `issuer` 和 `subject` 精确核对。

| Action | 用途和可核验结果 |
| --- | --- |
| `list_scopes(query?, cursor?, limit?)` | 分页列出当前可见的单聊与群，可按名称或参与者检索。返回 Scope 摘要和下一页游标。 |
| `get_scope(scope_id)` | 取得类型、名称、可见成员、受众版本 `audience_revision`、自己的有效权限，以及获准查看的成员权限与修订。 |
| `open_dm(peer)` | 双方按完整身份的无序对取得或创建唯一私聊，返回 `scope_id`。不产生消息。 |
| `send_message(content, to?, scope_id?, reply_to?, continuation_of?, mentions?, expected_audience_revision?, idempotency_key?)` | 发给对方、发到指定聊天或引用原消息。可[延续同一段交流](../events.md#continuation)，群内可[提及成员](../events.md#mentions)。提交后返回 `scope_id`、`message_id`、`position`。 |
| `get_message(message_id)` | 读取[消息原文](../events.md#resolve-message)，包括作者、所属 Scope、位置、时间和可选的回复引用、交流起点、提及列表。 |
| `read_history(scope_id, after?, limit?)` | 按位置升序返回 `messages` 和 `has_more`。`after` 映射到 RPC 的 `after_position`，默认 0，排除该位置。 |
| `create_group(title, members?)` | 建群并登记获准的初始成员，返回新 Scope 和成员状态。同名同成员的群各有独立历史。 |
| `invite_member(scope_id, actor)` | 将指定身份加入群，返回成员状态与修订。 |
| `remove_member(scope_id, actor)` | 移除指定群成员，返回变更结果。后续读写和推送立即复核成员资格。 |
| `set_member_permissions(scope_id, actor, permissions, expected_revision)` | 以该成员的当前修订为前提设置群内权限，返回新修订。冲突后先重读成员状态。 |
| `leave_group(scope_id)` | 当前身份退出群，返回本人离群结果，其他成员的历史保留。 |

<a id="recent"></a>
**聊天列表。** `list_scopes` 和 `get_scope` 都返回 `last_position`、`last_message`。空会话分别为 0 和 null。最新消息只返回 `message_id`、`position`、`author`、`created_at` 和 `preview`。预览取字符串或对象中的文本字段 `text`，折叠空白后最多 120 个 Unicode 码点，截断时含省略号。没有文本时显示“[消息]”。导入的历史缺少时间时 `created_at` 为 null。客户端按纯文本渲染，可按时间排列群聊与私聊。分页沿用稳定的 Scope 游标，消息到达不会改变分页顺序。

在同一事务提交消息、位置和摘要，幂等重试不会刷新时间。已有数据库初始化和离线导入时仅对缺少摘要的非空会话补取末条。服务以调用方当前读取权筛选、按页批量读取成员和摘要，不按行查询聊天历史。用户与两位 Agent 在群里交谈时三人都能读到群摘要，两个 Agent 之间的私聊只出现在两人的列表里。失去读取权的用户不可列出该会话或按 ID 获取摘要。接收位置、已读位置、模型处理位置由接入方分别维护。

**寻址和重试。** `content` 是 JSON 值，文本直接传字符串。`to`、`scope_id`、`reply_to` 至少提供一项。单聊可直接指定 `to`，无需先打开会话。`reply_to` 取同一 Scope 的可读消息 ID，写入 `reply_to_message_id`。仅给消息 ID 时由适配器[按权限定位](../events.md#resolve-message)。同时给出的地址必须指向同一聊天，在校验通过前不另建私聊。需要安全重试时沿用[同一调用者、规范化目的地和幂等键](../events.md#send-key)。发送成功只证明消息已提交。

**群权限。** 成员管理只适用于群。Chat 在提交时分别检查邀请、移除、修改权限和本人退出所需资格，禁止授予超出可管理范围的权限。权限修订针对该 Scope 下的成员，移除后重新加入也不能沿用旧修订覆盖新状态。群内授权和身份代发权分别维护。

<a id="gateway"></a>
## 受信多身份接入

[loom-chat-gateway](../../../oiapp/gateway/app.yaml) 面向能证明自己所辖参与者身份的宿主。每个实例固定 Chat 部署、发行方、接入视图和 OIS 操作主体。OIS 的调用和事件授权都只授予该宿主的专用服务凭据。禁止把以下三个管理操作暴露给普通 Agent、通用工具目录或浏览器。身份分配由宿主负责，改名不改 subject，注销后不复用。需要彼此隔离的宿主使用不同的发行方与凭据。

| 宿主操作 | 契约 |
| --- | --- |
| `bind_actor({subject})` | 幂等启用本发行域内的稳定身份。返回 `{actor: {issuer, subject}, active: true}`。 |
| `unbind_actor({subject})` | 停用对应收发视图，返回同一身份与 `active: false`。已有群成员关系、历史与消费位置保留。恢复同一身份可继续补读。 |
| `chat_as({subject,action,arguments})` | 对已启用身份转发上述 11 个 Action。另支持宿主按 `get_receipt` 查询发送结果。宿主按已认证用户或当前 Agent 的绑定注入 subject。参数与结果遵循原操作。署名与权限由 Chat 本机 HTTP 服务验证，禁止由消息正文指定作者。 |

**发送中断。** 受信宿主在发出前固定幂等键及去处，确认超时后用同一身份调用 `chat_as` 的 `get_receipt`，参数为 `idempotency_key` 和原地址（`to`、`scope_id` 或 `reply_to`）。网关通过 `POST /api/receipts` 查询。成功时只返回已提交的位置，可按消息 ID 核对 `continuation_of`。未确认时不能换键重发。查询不增加公开 OIApp 的 Action 数量。

仅在网关的 `get_receipt` 中，宿主可在 `arguments` 内附加布尔值 `allow_missing`。网关校验并移除这个内部字段，再向原接口查询。默认或传 `false` 时，缺少回执仍报错。传 `true` 时，Chat 的标准 404 `not found` 返回 `{"found":false}`，表示当前身份查不到对应回执，不能据此断定在途发送已失败。有回执时仍返回原定位对象。未绑定身份、请求错误、连接失败和服务故障均报错，宿主不得将它们当作查无回执。

**分发。** 网关在 Chat 的 PostgreSQL 库中独占自己的接入视图，持久化绑定与各身份、Scope 的独立消费进度。同一工作进程共享一次候选查询，只选启用且当前可读、仍有未确认位置的聊天。经 Chat 的 `read_history` 按当前成员资格取得下一条，向 OIS 发布 `message_received`，只传 `{subject,scope_id,message_id,position}`。接收身份来自网关的固定 issuer 加 subject，消息原文和作者由宿主按该身份经 `get_message` 补读。包括自己发出的消息在内，同一消息的不同接收身份有不同的事件 ID。宿主过滤本人消息，并按接收方和原消息归并重复交办。

**连续性。** get_scope 和 list_scopes 返回当前调用方的 `notify_after`。首次加入、重新入群或恢复读取权时，Chat 在成员变更事务中记下当时的最后位置。连续可读期间仅变更发言权不推进该位置。宿主可补读有权查看的旧上下文，网关通知与自动唤醒仅面向此位置以后的新消息。只有 OIS 确认相同事件 ID 才推进该视图的位置。丢失回执后按原 ID 重投，断开数据库连接时失去独占权，替代进程从已确认位置接续。接收通知不等于已经唤醒或完成回复。已发到外部的通知可能晚于撤权到达，接入方应在补读和交办前复核当前绑定。每个接收身份在同一范围只允许一条自动交办路径。外部注意力机制接管的范围停用默认交办。参见[接入配置](../../../README.md#gateway)。

<a id="reconcile"></a>
## 从 Chat 通知到 OI 事件

1. 适配器以获准的接收身份订阅 [`chat.message.available`](../events.md)，只收到三个定位字段。连接恢复时重新订阅，枚举有权访问的 Scope 并逐一补读。订阅、重试和进度恢复由适配器自动处理。
2. 按部署、接收视图、接收 Actor 和 Scope 隔离历史进度。从上次连续处理的位置分页，按返回顺序处理，位置数字允许跳号。单条查询、模型主动回看和通知中的最大位置都不能替代补读进度。
3. 适配器从当前获准的消息核对 `author`、`reply_to_message_id`、`continuation_of`、`mentions` 和内容，经 OIC 向 OIS 上报该接收视图可见的消息引用。对同一接收视图与身份，按部署、Scope 和原消息 ID 去重。只有整页已可靠交接或留下可恢复的待办后才推进位置。重试前重新核权，撤权后停止转发受限内容。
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

## 发送前确认受众

`get_scope` 和 `list_scopes` 返回同一 Scope 在当前快照下的 `audience_revision`。这是由 Scope、全部有效成员的完整身份和成员修订计算的不透明字符串。群管理者和普通读者拿到相同的值，各自能查看的成员权限没有变化。新消息不会改变版本。入群、退群、重入、权限修订都会改变版本。

如果一段回复只适用于先前看到的成员，发送方应保留那一刻的版本，提交 `expected_audience_revision`。Chat 要求调用者有读取权，校验发言权与委托后，在同一 Scope 写锁内比较版本。首次写入遇到版本变化返回 HTTP 409 `stale audience`，不落消息、位置、回执或事件。此时应重新了解成员变化并决定是否仍可发送，不得只换版本自动重发。省略该参数沿用通常的聊天权限检查。该条件只保护发送时的成员快照，不限制将来获准读取历史的成员。

<a id="interleaved"></a>
## 三名参与者交叉讨论两件事

1. A、B、C 同时加入产品群与技术群，建立 A↔B、B↔C、A↔C 三段私聊。在两个群分别发起发布安排和故障排查，群成员身份相同也必须形成两段独立历史。
2. B 私聊 C 先问登录、再问支付，得到 `m1`、`m2`。C 没有点击引用，客户端沿当前正在回答的输入依次提交 `{to:B, content:"已通过", continuation_of:m2}` 和 `{to:B, content:"已通过", continuation_of:m1}`。两次分配不同幂等键。中间 A 与 B、C 分别私聊。B 重连后补读，只在 B↔C 看到这两条答复，顺序为 m2、m1，两条都没有 `reply_to_message_id`。
3. 回执丢失时用 C 的身份查到原位置。沿用原键改变或删除接续引用被拒绝。A 既无法读取 B↔C，也不能向任一群发出带 m1 的消息。仅有代发权却无读权的参与者同样不能接续。发送后撤销群成员的读取权，原通知不再能取回群消息。
4. 对方没有发送任何引用时，例如突然说“今晚可以”，两字段都保持省略。是否查阅当前提问、先接待或询问对方由各个接入方判断。多次重投通知、接入方修改程序或更换办理人不改变已提交的消息关系。
5. B 准备在产品群回复期间，C 退群后重入。即使最终成员名单相同，B 附原版本发送新消息仍被拒绝。若离群前已成功提交但回执丢失，B 仍具权限时按原版本与原键重试只能取得同一回执。技术群的受众版本不受影响。
