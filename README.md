# Loom Chat

Loom Chat 的目标是独立提供单聊与群聊。一个 Actor 可以给另一个 Actor 发消息，也可以向群发言。Scope 标识这段历史，连接关闭后仍可按权限补读。

- [已确认的项目目标](docs/goal-shaping/current/loom-chat/design.md)
- [聊天语义与架构](docs/spec/README.md) · [主体身份与代发规则](docs/spec/README.md#identity)
- [消息、通知与重试](docs/spec/events.md) · [消息结构](docs/spec/message-events.v1.schema.json)
- [官方 OIApp 的 11 个 Action](docs/spec/reference/actions.md#actions) · [等待 Hansion 回复接口设计](docs/spec/reference/actions.md#hansion-reply)
- [首版验收用例](docs/goal-shaping/drafts/loom-chat/initial/design.md) · [联调判据](docs/spec/events.md#恢复与联调判据)

**开发状态。** 当前有目标、协议草案和 Core 接入测试。测试宿主使用本地单值身份、预置群成员，覆盖零插件收发、重启补读和撤销读权等场景。它尚未覆盖正式的 `ActorRef`、跨发行方身份和多程序代发。实现公开协议时以 Spec 中的消息结构为准，不沿用测试宿主的简化字段。
