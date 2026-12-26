# Chat 主服务的构建与 DevOps 更新

[项目目标](../../goal-shaping/current/loom-chat/design.md) · [运行配置](../../../README.md) · [CI 工作流](../../../.github/workflows/server-build.yml)

## 构建范围

仅在 `main` 推送或对 `main` 手动触发时构建。工作流从触发提交取出固定清单中的 Git 文件，生成 Linux amd64 服务包 `chat-server.zip`。同一提交的文件顺序、时间、权限、换行和压缩方式固定，可用干净仓库中的 `python3 -B ci/build.py --out ../dist` 复现，输出目录须不存在。随包的 `source.json` 与 `SHA256SUMS` 可核对仓库、完整提交、平台、制品名、大小和 SHA-256。

包根含 `chat_runner.py`、`server.py`、`chat.py`、`schema.sql`、`event_bus.py`、`worker.py`、`app.yaml` 和 `requirements.txt`。清单保留官方适配器的接口，入口改为 [chat_runner.py](../../../chat_runner.py)。同一进程独占接收视图并在回环地址运行 HTTP 服务。站点提供 Python 3.10 以上环境及满足依赖声明的库。个人适配器和受信多身份网关走[独立的 Registry 发布](../../../.github/workflows/registry.yml)，不能用其中任何一个替代主服务整包。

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
