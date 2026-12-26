# Chat 主服务的构建与 DevOps 更新

[项目目标](../../goal-shaping/current/loom-chat/design.md) · [运行配置](../../../README.md) · [CI 工作流](../../../.github/workflows/server-build.yml)

## 构建范围

仅在 `main` 推送或对 `main` 手动触发时构建。工作流从触发提交取出固定清单中的 Git 文件，生成 Linux amd64 服务包 `chat-server.zip`。同一提交的文件顺序、时间、权限、换行和压缩方式固定，可用干净仓库中的 `python3 -B ci/build.py --out ../dist` 复现，输出目录须不存在。随包的 `source.json` 与 `SHA256SUMS` 可核对仓库、完整提交、平台、制品名、大小和 SHA-256。

包根含 `chat_runner.py`、`server.py`、`chat.py`、`schema.sql`、`event_bus.py`、`worker.py`、`app.yaml` 和 `requirements.txt`。清单保留官方适配器的接口，入口改为 [chat_runner.py](../../../chat_runner.py)。每个进程都有本机 HTTP 监听器。站点提供 Python 3.10 以上环境及满足依赖声明的库。个人适配器和受信多身份网关走[独立的 Registry 发布](../../../.github/workflows/registry.yml)，不能用其中任何一个替代主服务整包。

<a id="replicas"></a>
## 一个接收视图的多个服务副本

- **入口。** 普通独立启动独占配置端口和接收视图。使用副本池时，OIC 为每个进程传入非空的 `LOOM_OIC_REPLICA_ID`，保留原 `config.port` 作为本机代理入口。进程直接绑定 `127.0.0.1:0`，核对操作身份、数据库和事件中继后，通过 `ready` 帧顶层的整数 `http_port` 报告实际端口。OIC 可用 `GET /health` 检查候选，摘流后关闭工作进程的标准输入。入口仅供受信宿主访问。旧版独占端口时首次切换须单独交接监听权。
- **读写。** 所有就绪进程均可处理 HTTP 和 OI 调用。各副本使用同一数据库、Redis 流、发行方、Actor 和操作身份。相同的 `deployment`、`view_id` 与 Actor 确定唯一接收视图。临时副本编号和监听端口均不参与寻址、授权、幂等、订阅或事件编号。已有操作身份不匹配时须拒绝启动。
- **接收。** 同一视图只有一条 PostgreSQL 会话持有接收锁。其他副本周期尝试接管，不打开该视图的消费订阅。持锁者沿用原订阅和 `coverage`，按[事件协议](../events.md#durable)补读。OIS 确认后才记录进度，先前的未确认事件可重复到达。失去锁的进程退出，禁止沿用旧会话推进消费位置。每库向 Redis 发布事件引用的选主与此锁相互独立。
- **升级。** 每批先接入健康候选，再摘流旧进程，等待在途操作完成后关闭。长连接可能需要重连，使用原订阅标识续读，以新代次确认。写入结果不明时用原幂等键核对，同一消息按原编号去重。多进程不能消除单宿主、数据库或代理本身的故障风险。

[整包验收](../../../tests/test_server_package.py)在独立库和流上启动三个真实进程，经协议帧调用各副本，核对回环地址、业务读写和身份冲突拒绝。强制终止尚未拿到回执的接收进程，验证接管者补送同一事件并继续推进。逐个交叠替换其余进程，同时向仍接流量的进程发起授权读取。

要复跑[真实 OIC 联测](../../../tests/oic_rollout.py)，将 `LOOM_TEST_OIC_BINARY` 指向支持 `app rollout` 的 OIC 可执行文件，`LOOM_TEST_DATABASE_URL` 与 `LOOM_REDIS_URL` 指向可丢弃的本机测试服务。测试账号须能创建和删除测试数据库。确保 OIC 的 PATH 能找到装有[运行依赖](../../../requirements.txt)的 `python3`，在仓库根目录执行以下命令。

```sh
python3 -B -m unittest discover -s tests -p test_server_package.py -v
```

检查 `test_real_oic_rollout_and_rollback_resume_stream` 确实运行并通过。它使用全新的临时 OIC 配置，不接入 OIS。单实例让出端口后，OIC 启动三个副本，每批只加一个候选，旧实例保持服务直到候选就绪。先拒绝无法启动的候选，再切到内容不同的测试包并退回原包。全程从固定入口读取同一群，不重试。两次换代均验证已发未确认的 SSE 事件可按原订阅补收，旧代确认返回 409，新代确认返回 200。实际站点另验 OIS 事件投递和接入方自动重连。

## 数据兼容审核

[构建程序](../../../ci/build.py)从触发提交往前查找最近一次修改以下任一文件的提交。`source.json` 的 `dependencies["data-contract"]` 保存其完整 40 位提交号。浅克隆或无法取得版本时停止构建。

```sh
git log -1 --format=%H "$GITHUB_SHA" -- schema.sql oiapp/worker.py chat.py event_bus.py
```

`schema.sql` 定义数据库结构，`oiapp/worker.py` 也初始化身份绑定和接收进度。持久化消息与幂等指纹由 `chat.py` 写入，`event_bus.py` 负责事件投递记录和 Redis 引用。独立网关与离线迁移程序不随主服务交付。新增存储路径时须同步更新构建范围和测试。

签收与兼容审核各自独立。站点须将候选契约与获准版本对照，未知或变化时先审查既有数据读写、迁移、备份及回退条件。此提交标记用来筛选需要复核的改动，不能单独证明兼容。

## 签收与上线

[制品测试](../../../tests/test_server_package.py)核对包内容和可复现性，使用临时 PostgreSQL 与 Redis 从包中启动服务并验证重启后可读原群。构建和测试通过后，GitHub Release 使用 `loom-ci-<完整提交>` 标签。另一个作业在仓库变量 `LOOM_SERVER_DELIVERY=true` 且已配置 `LOOM_SERVER_HOST` 时用 GitHub OIDC 交付 DevOps。接收端须核验仓库、工作流、主干引用、提交与指定制品摘要。只有已签收的候选才能走站点的检查更新流程，签收不触发上线。

使用 DevOps 核对运行 Release 和候选，预览后由获准主体发布。站点保留端口、发行方、身份、接收视图、凭据文件、原 PostgreSQL 数据库和 Redis 流。服务更新不改其他客户端授权。按原操作号跟踪结果，核对制品、OIC 就绪状态和 HTTP `/health`。出现故障时按历史 Release 选择可恢复的旧包，另行核实数据库变更的可回退性。涉及数据迁移时先按[迁移说明](../../../README.md#从旧部署迁移)备份，回退程序不会还原数据库。
