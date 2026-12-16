# LLM Gateway Antigravity Handoff v1.1

D01–D54 已冻结，与 Codex v1.1 共用完全相同的产品规格、验收标准、实施计划及待验证清单。本包仅适配开发 Agent 的启动和执行方式，不改变架构。

1. 解压全部文件到目标 Git 仓库根目录；已有代码先检查冲突，不覆盖源码。
2. 在 Antigravity 打开该工作区。将 ANTIGRAVITY_RULES.md 作为项目规则内容（若当前版本支持项目 Rules，可通过界面配置；否则由启动 Prompt 显式读取）。
3. 将 START_PROMPT.md 内容发送给 Agent，允许其在授权范围内执行本地开发和测试。
4. 检查每阶段的真实验收证据。旧规格和历史讨论另存，不放入开发目录。

不要让 Codex 与 Antigravity 同时修改同一工作树；若并行开发，使用独立分支或 worktree，统一集成验收。
