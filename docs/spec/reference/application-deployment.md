# Chat 的部署和事件绑定

[chat](../../../deploy/chat/deployment.yaml) 使用 OIC 托管的[完整服务包](server-build.md)。源码 `oiapp/app.yaml` 定义接口，产物必须包含 `chat_runner.py`、HTTP 服务、事件投递与存储代码。仅有 Registry 单人适配包时缺少服务制品。[chat-gateway](../../../deploy/chat-gateway/deployment.yaml) 是按需托管的多身份网关，依赖 Chat 和单独的主体委托。已有服务不随网关停启。

| 消费方引用 | 核验结果 |
| --- | --- |
| `journal` → `loom.events/store` | 与 RA 同一 PostgreSQL 集群，Chat 的 `LOOM_DATABASE_URL` 连接独立库与角色，副本复用同一分配 |
| `notifications` → `loom.events/bus` | `LOOM_REDIS_URL` 指向同一 Redis 与逻辑库，`LOOM_REDIS_STREAM` 与 RA 相同。只按 ID 在自己的 Journal 回查，非本服务记录不得作为消息转发 |
| `directory` → `loom.oi/server` | 核对承载 OIC 的逻辑 OIS 身份。不得复用其他应用的调用授权或发行方凭据 |

实际连接由受信宿主注入，预览只给出目标和缺项。独立启动仍遵循[运行说明](../../../README.md)。升级前验证数据契约。验收时跨仓交换安装顺序，核对数据库隔离、通知流一致、消息投递和断开后的补读。单独回滚网关不能变更 Chat 或 RA 的 Release。
