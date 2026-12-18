# LLM Gateway v1.2 — Component 增量开发规格（Antigravity）
发布日期：2026-12-16
适用：已经按 v1.1 开发或正在开发的 LLM Gateway。目标是在原工程中增量实现本轮确认的组件运行、管理、发布机制，不重写已有业务能力。此文档可单独交给 Antigravity；完整 v1.2 包中的 SPEC.md 与 ACCEPTANCE.md 为统一产品和验收基准。本文件将本轮讨论转为工程要求，不是实现完成声明。

## 1. 本轮变化与决策
原 D01–D54 其余有效约束保留（六阶段/11 Hook、Pipeline/Order、强制治理、Go、Web、普通与 SSE、自研 Agent、Provider、额度计量、K8s 等）。以下编号为本次整理新增的工程决策归档，用户已原则同意采用这些机制，具体接口、尺寸与部署参数由可测原型决定。不将每个实现细节表述为单独人工确认。
| 决策 | 本轮目标 |
|---|---|
| D55 | Component 自描述：ID、版本、兼容协议、实际 Hook、配置 JSON Schema |
| D56 | Web 读取 Schema 自动生成配置表单，兼容高级 JSON，统一后端校验 |
| D57 | 外部模型、检测服务、凭证使用授权资源引用；SecretGuard 为验证场景 |
| D58 | 分离安装包、配置实例及 Pipeline 引用；同一组件多实例独立配置 |
| D59 | 面向独立开发者的 ZIP 包标准（预编译可执行文件 + manifest + schema） |
| D60 | 导入解析、安全校验、批准、安装、握手注册；导入不等于运行 |
| D61 | 组件安装、发布、启停、升级、回滚、卸载；API/Web/YAML 共用机制 |
| D62 | Gateway Master + 本地独立 Component Worker；不使用动态 Go .so 或运行时编译 |
| D63 | 默认一条 Pipeline，按业务明确需求才使用多条；原 Hook/Order 不变 |
| D64 | SDK 封装本地 IPC，优先 gRPC/Protobuf over UDS，减少无必要序列化 |
| D65 | Nginx 式组件 Reload：候选验证、原子发布、旧代排空、失败不破坏当前 |
| D66 | 多副本各自 Worker 和独立 Reload，普通短时版本混合可接受，最终收敛 |
| D67 | 明确本地临时状态与可信共享业务状态；首期不引入共享内存 |
| D68 | 真实独立组件导入、Reload、故障、双副本和 IPC 性能作为验收门禁 |

**替代 v1.1 冲突项：** 编译期固定组件注册 → Worker 运行时注册；新增组件需重编译及重启 Gateway → ZIP 导入并 Reload；仅 JSON/YAML 编辑 → 通用 Schema 表单；“无动态插件” → 允许可信 ZIP Worker（不是任意第三方代码或独立部署微服务）。旧纯静态 Component 机制只可作短期迁移脚手架，不是两套长期开发接口。核心身份、Provider、Transport、不可绕过门禁及权威业务服务继续内置。既有实现不可盲删；先迁移并跑全量回归。

## 2. 目标系统与开发者体验
```text
                         Web / API / YAML
                               |
                 包仓库、配置实例、desired 版本
                               |
         +---------- 同一容器/部署单元 -----------+
Client ->| Gateway Master (Kernel, HTTP, Pipeline) |-> Provider
         |   | IPC       | IPC       | IPC        |
         | Router       SecretGuard  RateLimit    |
         | Worker       Worker       Worker       |
         +----------------------------------------+
                              |
                    PG / Redis 等可信 Core Services
```
组件 Worker 不监听对外业务 HTTP；只通过 Master 参与 Hook。每个活跃组件版本通常一个本地 Worker，多个实例共享同 Worker 而实例配置/请求状态隔离，候选与旧版本允许暂时并行。安装组件不必启动，启用也不自动成为任何 Pipeline 的成员。
未来开发新组件，只使用 SDK 和 ZIP 打包规范。Web 无需知道 SecretGuard 的业务代码，也不为以后每个组件增加专用表单页面。
```yaml
# 示意 manifest.yaml；实际字段按公开 SDK 等价实现并保持稳定
id: secret_guard
version: "1.0.0"
sdk_protocol: "1"
platform: linux/amd64
entrypoint: bin/secret_guard
hooks:
  - OnRequestReady
  - OnUpstreamRequestReady
services:
  - approved_detector_call
schema: config.schema.json
```
```json
{
  "type": "object",
  "required": ["detector", "timeout_ms"],
  "properties": {
    "detector": {
      "type": "string",
      "title": "受信检测服务",
      "x-resource-type": "detector"
    },
    "timeout_ms": {
      "type": "integer", "title": "检测超时 (ms)",
      "minimum": 1, "default": 500
    },
    "threshold": {
      "type": "number", "title": "检测阈值",
      "minimum": 0, "maximum": 1, "default": 0.8
    }
  },
  "additionalProperties": false
}
```
示例阈值/超时仅演示 Schema，不是 SecretGuard 的生产推荐值；真实接口和质量验证决定字段与参数。detector 引用受信资源，不是任意外部 URL；凭证由可信层保管。待检测原文仅在明确批准的检测边界流转。不能将待保护数据发送到普通未批准的外部 LLM。
```yaml
# 示意实例和 Pipeline；其他实例定义省略，不要求新增固定 YAML DSL
component_instances:
  guard_default:
    component: secret_guard
    version: "1.0.0"
    config:
      detector: approved_detector_a
      timeout_ms: 500
      threshold: 0.8
pipeline:
  name: default
  components:
    - model_router
    - guard_default
    - model_rate_limit
  # 默认顺序已满足要求时，不设置 Order
```
Pipeline 列表使用 instance ID，每个 Hook 自动过滤该 Hook 已挂载实例。Hook 局部 Order 仅在需要时指定完整排列；不能移动到别的阶段、任意去除必选 Handler。H08/H09 流处理次序必须相容。Kernel 原 11 Hook 定义、次数和强制门禁不变；不引入额外 zone、DAG 或工作流引擎。11 Hook：OnRequestHeaders(H01)、OnRequestReady(H02)、BeforeUpstreamAttempt(H03)、OnUpstreamRequestReady(H11)、OnUpstreamHeaders(H04)、OnUpstreamData(H05)、OnUpstreamAttemptEnd(H06)、OnResponseHeaders(H07)、OnResponseData(H08)、OnResponseEnd(H09)、OnRequestComplete(H10)。SSE 0/1/N、逐级 EOF、提交后终止、取消清理仍按 v1.1。

## 3. 增量任务包

### T01 — SDK、Worker、Hook IPC（先打通真正的最小闭环）
- Gateway 命令启动独立子进程，不经 Shell；私有 UDS，每代端点唯一。首期选 gRPC/Protobuf 持久连接（若有证据采用等价实现，记录兼容、并发及性能依据）。Master 管理启动、初始化、握手、健康、执行、停止及有界重启。
- SDK 开发者只写 Register 与 Hook Handler，不自行写 IPC；Worker 握手提供真实 Handler/协议/声明权限信息。Master 验证 Manifest 与真实注册一致并编译 Pipeline。
- Master 权威 Context，IPC 传按 Hook 最小数据投影、调用 ID、request/attempt/stream/instance ID、期限和版本/代；返回 typed patch、Action、结构化错误和流事件。校验字段权限/动作/版本，非法返回不部分生效；身份、凭证、目标授权、最终外发等仍由 Kernel 控制。不得传整个 Context 或 Go 指针。
- 支持并发、串行 Handler 次序、IPC 消息上限、超时、取消、队列上限、背压；晚到结果不生效，重复调用不盲目重试。SDK 暴露已有 Core Services 的窄接口，反向 RPC 不死锁、有期限，并校验调用者、权限、资源/额度、计量和递归，禁止任意网络/原始 DB/密钥访问。
- Worker 维护有界且隔离的请求/流/实例状态；异常时 Master 仍权威清理，远端 H06/H10 尽力完成而非承诺崩溃后的 exactly-once。安全组件失败拒绝；非强制降级需显式策略。
- 实现一个独立最小组件，可多 Hook、配置、指标、私有状态，通过 IPC 实际执行。长 SSE 流和两个同时缓冲组件验证顺序、逐级 EOF、取消；不因 IPC 性能跳过事件审核。

### T02 — ZIP 导入、安全安装及版本注册
- 规范 manifest.yaml、config.schema.json、bin/<entrypoint>（README 可选）；预编译平台匹配 Worker，不在 Gateway 编译；包摘要+ID/version 不可变，可追溯，并拒绝同版本不同内容。
- Web/管理 API 上传→检查→解析→持久化→可信来源审核→安装。不执行 ZIP 脚本，不自动运行。限制上传和解压/文件数/单文件大小，拒绝 traversal、绝对路径、symlink/hardlink、重复路径、非合法入口、协议/平台不匹配和非法 Schema；验证实际启动文件摘要。
- 仅平台管理员批准可信组件运行；权限审计，低权限用户、隔离可写目录、精简环境、限制网络/资源。独立进程不是不受信代码安全沙箱，禁止公开插件市场、租户任意上传执行；隔离做不到则限制部署范围，报告缺口。
- 实际握手检验 Hook 与权限声明；状态可查。包与实例分离，实例指向版本+摘要+配置。卸载检查 active/candidate/draining/rollback 依赖；不删除仍引用的文件。保留必要回滚产物。

### T03 — 动态配置表单与资源引用
- Descriptor/Schema 返回给通用 Web 表单，支持字符串/数字/整数/布尔/枚举/必填/默认值/范围/嵌套对象/数组；高级 JSON 编辑作为补充。不支持的 Schema 明确拒绝或使用保持完整语义的编辑方式。
- 后端统一 Schema、语义、版本、资源存在/授权/作用域校验，填充默认值并保存草稿；显式发布才生效。支持同组件两实例配置独立。
- x-resource-type 等有限注解从已授权模型/检测服务目录提供选择；SecretReference 不回显密钥、不允许默认值明文。调用只经受控可信服务。强制 SecretGuard 配置缺失、检测不可用或被停用不得放行。
- Web 支持上传、配置、启停、发布/回滚/卸载、实际 Hook 与链、Worker 健康/PID/版本/失败原因显示；与 CLI/YAML/管理 API 同一后端发布流。不得新增组件专用页面来冒充通用表单。

### T04 — 独立 Reload/回滚
```text
候选配置 + 产物 -> 安全校验 -> 新 Worker/配置代 -> 握手、初始化、就绪
                                                        |
                                          原子切换活动快照
                                           /             \
                                老请求固定旧代        新请求使用新代
                                有界排空/回收          新版本服务
```
- 发布范围是完整一致快照（组件版本/摘要、实例配置、顺序、模型/资源/权限）；本地串行提交，失败候选在接流量前销毁，旧版不受影响。
- 配置修改不破坏正在运行的请求；复用 Worker 时必须创建独立不可变实例，否则使用同版本新执行代。升级只影响相关 Worker，不重启 Gateway 或无关 Worker。旧请求所有 Retry/SSE/EOF/清理继续同一代；超期安全取消并释放，不能无限等。
- 回滚是重新校验并激活兼容历史快照，不可恢复已撤销策略/凭证/包。紧急撤权或强制策略失效优先，受影响旧请求拒绝或取消。
- Master/Worker 崩溃分别恢复；未就绪 worker 不进入链，重启退避；Master 恢复最近有效未撤销版本，核查目标版本、清理孤儿/残余租约。计量不依赖 Worker 回调成功。

### T05 — 多容器与状态
- 每个数据面网关容器有自己的 Worker；共享已批准的不可变产物（复用现有 PG/持久制品存储）与 desired 配置版本，不共享进程、不通过跨 Pod IPC 调用 Component。
- 控制面按修订发布，各本地 Master 独立获取、校验、Reload、回报 desired/active/错误。普通更新允许短时不同版本，只要业务数据/协议、共享额度及安全权限兼容；故障重试及版本有效期有界。新增副本完成所需产物和 Worker 就绪才接流量，过期/撤权按强制门禁。无全局原子切换/分布式锁/2PC/K8s Operator。
- 每次请求的 Context/流缓存/临时状态留在本地，Redis/PG 继续承担全局额度、账目、租户及配置发布。不可因不同组件版本使用不同全局额度键导致重复额度；跨版本共享数据语义需兼容。
- **不做 Shared Memory**。本期不使用 mmap、跨容器共享内存、字段分类、零拷贝传输或预建双通道。用 SDK + IPC 最小投影封装传输。先测 serialization、IPC RTT、事件频率、排队、内存/CPU；存在显著瓶颈再提交下一轮方案。K8s 生态不先行设计，仍保留原首期最终双副本 K8s 验证。

## 4. 验收矩阵（增量硬门禁）
| ID | 真实验证 | 必须证据 |
|---|---|---|
| A12-01 | Gateway 已运行，再独立构建陌生测试组件 ZIP，上传、配置、发布、多 Hook 执行；两个实例与 Order | Gateway 构建摘要/PID、Worker PID、测试输出、真实执行链；无需改 Gateway/前端专用代码 |
| A12-02 | 恶意压缩路径/链接、大小、伪 manifest、平台/协议错误、篡改、越权、明文资源 | 候选拒绝，旧版仍有效，限制和审计证据；不声称完整沙箱 |
| A12-03 | 未见过的 schema 自动表单、多个字段类型/默认、后端独立校验、外部模型/SecretReference | 真实 UI/API/YAML 联动、资源/版本记录、不泄露凭证，SecretGuard 失败拒绝 |
| A12-04 | 真实 IPC 并发、取消、迟到结果、权限、SDK 回调（如采用）、流顺序/0/1/N/EOF | 超时、Action/patch 拒绝、隔离、背压、无未审核数据 |
| A12-05 | v1→v2 代码升级、只修改配置、失败发布、回滚、停用、卸载 | 普通和长 SSE 请求新旧代固定，Gateway 与无关 Worker 不重启，旧代回收；撤权例外、审计 |
| A12-06 | Worker kill、永久阻塞、Master 各发布边界崩溃、依赖故障 | 限制、恢复、租约和计量、无重启风暴/孤儿；关键策略不放行 |
| A12-07 | 两独立容器/部署单元（后续原 K8s 双副本）；一边故意慢更新/失败再恢复，新增副本 | 各自本地 Worker、可观测版本差异、最终收敛、共享额度不放大、撤权和就绪门禁 |
| A12-08 | Mock Provider，复跑原候选性能基准并真实测 IPC | 4vCPU/8GiB 为整个部署单元；普通 1KiB 输入/输出 100 RPS 15min、SSE 200 并发×10事件/秒 60秒流；基础额外 P99≤10ms 为候选指标；0/5/10/20 轻量组件及 metadata/1/10/100KiB/1MiB 大 payload 单列，实际吞吐、时延、序列化、队列、错误、CPU/RSS/GC/alloc、双代开销；不虚构、不以大包沿用小包门槛 |
| A12-09 | 公开 SDK/示例、打包格式、运维、完整回归 | 从独立工程新建 ZIP 的操作记录、协议手册、完整适用 v1.1 门禁、不降低安全/性能要求 |

真实性标准：Go build/test/race、集成/故障注入、可用真实 Web 验证，保存命令、环境、代码/配置版本、原始数据与限制；模拟测试与真实进程/真实供应商/真实 Agent 区分。性能不达标先定位和复验，阈值变化需人工确认。未授权实际付费调用、缺真实检测资源或 K8s 环境不得伪造完成。

## 5. 在已有仓库的迁移顺序
1. 先盘点 Git、工作树改动、当前架构、注册、Context、配置发布、实际组件与测试；保护用户修改。记录既有基线测试，区分旧功能缺口和新增需求。
2. 设计最小 SDK/IPC 协议，真实启动两版本示例 Worker，优先完成 H02/H11、普通/SSE、失败候选与 Reload 原型，实测 IPC 延迟；不先建复杂管理平台。
3. 实现包导入、安全校验和配置实例；以陌生组件验证安装启用无需重启 Gateway；迁移已有可插拔 Component，一次一项、等价行为回归；保留可信内核服务。临时适配器只用于迁移，完成后删除无必要旧路径。
4. 改造 Web 组件管理、Schema 表单、资源引用、Pipeline/实际执行链；实现真实发布/审计/回滚，不只静态演示页面。
5. 补多副本发布及状态恢复；完整故障与性能、原业务回归；符合环境时验证 K8s。交付可用工程及证据报告；若范围有关键阻塞则报告实际缺口。
不要求迁移前先推倒仓库、重构所有目录或改变既有公开 API。行为差异由测试和有效规格决定。

## 6. 增量开发启动 Prompt（复制给 Antigravity）
你负责在当前 Git 工程完整实现《LLM Gateway v1.2 — Component 增量开发规格》，不是重新开发 Gateway。先阅读本文件；若根目录同时有新 v1.2 SPEC.md / ACCEPTANCE.md，以这两份为完整产品与验收基准。旧 v1.1 的未受影响要求继续有效，冲突按本轮替代列表处理，不混用旧静态组件设计。先检查实际代码、Git、已有测试及环境，保护用户修改，建立 PROGRESS.md 或等价任务/证据记录，明确适用门禁。

采用 Loop 心流自主推进，不停在设计阶段。每轮执行：自检目标/边界/可用环境 → 选择最小可执行下一步 → 编码 → 运行真实测试 → 根据结果修复 → 独立复验与记录 → 下一轮。依 T01–T05 和迁移顺序完成 A12-01–09，并保留 v1.1 适用回归，不得虚构证据。允许为满足约束调整实现细节，但不得降低安全和验收要求。每次检查点记录已完成项、未完成项、实际测试证据、阻塞与下一动作，不需要输出隐含思维过程。遇到外部阻塞先推进独立任务；连续三次实质尝试无进展时换可行路径，仍无法解决则标记阻塞，不无限循环。只有必要的不可逆操作、真实付费/外部凭证使用、产品安全取舍或无法自主解决的阻塞才请求用户。不要自行启用共享内存、远程组件微服务或引入新协调系统。最终输出代码、真实可运行测试、SDK/包规范、功能报告、性能/安全/故障报告和未验收项；仅全部适用门禁通过才报告完整完成。受工具权限、依赖、会话上限限制时保留可恢复检查点，明确实际交付状态。
