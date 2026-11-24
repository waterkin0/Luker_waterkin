# Luker_waterkin

本仓库是 Luker 的派生仓库。项目介绍、安装说明和发行版请参阅 [Luker 原项目](https://github.com/funnycups/Luker)。

## `codex/dataStorgeChange`

**该分支正在测试中。**

- SQLite、MySQL 和 PostgreSQL 支持按消息逐行存储聊天，并兼容旧格式的聊天与备份。
- 跨 SQL 后端迁移按批复制和校验消息，保留消息顺序、时间戳和插件状态。
- 账户和管理员的储存页面按统一口径展示角色聊天、群聊和插件状态。SQLite 数据库及日志文件的实际磁盘占用单独显示。
