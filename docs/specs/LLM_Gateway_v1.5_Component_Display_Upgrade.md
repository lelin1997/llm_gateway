# LLM Gateway v1.5 — SDK 能力与组件输出自适配增量规格

状态：D81–D83 已确认；待工程实现及验收。日期：2026-12-17。基线：v1.4（D01–D80）。适用已有工程的 Antigravity / Codex 增量开发，也可用于新项目。完整开发包内 SPEC.md / ACCEPTANCE.md 是终态产品与验收标准。本文件不宣称已检查当前 Go 源码或完成实际开发。

## 1. 冻结决策与范围

| 决策 | 终态要求 |
|---|---|
| D81 | 稳定 Kernel Core 与按需扩展的 Core Services 分离。SDK 使用版本化、授权的窄服务接口及现有 IPC；新公共能力由宿主实现，不由插件任意注册宿主服务。 |
| D82 | Component 可选提供 Dashboard Descriptor，通用 Web 在原四种展示类型上增加 progress、status、steps。保留配置、组件日志、运营统计页签，不增加专用页面或通用 Dashboard 平台。 |
| D83 | 展示源支持 Config、Metrics、State；后端统一校验、授权、只读查询，区分目标配置、观测统计、真实业务状态；发布或改变流量策略仍经过原授权及唯一 Reload 入口。 |

新增普通组件的目标：只依赖公开 SDK 和 ZIP 规范，即可声明输入表单、Hook/数据范围、所需服务、日志/Trace/指标，以及输出展示。导入后无需修改或重编译 Gateway、无需专用前端代码。首次增加 D81–D83 宿主及 SDK 能力仍需正常 Gateway 升级；不把这次网关升级与后续组件独立 Reload 混淆。

本轮保留 11 Hook、Pipeline/Order、不可绕过门禁、独立 Worker、UDS/16B 帧混合编码、Handler 最小投影、请求级编码复用、增量快照、唯一 Reload、多副本、双层观测及普通遥测降级。没有真实需求不新增服务接口、存储系统、Hook 或工作流。

## 2. Kernel / Core Services / SDK 边界（D81）

```text
Component ZIP / SDK                 Gateway Master
  Register + Handler --- UDS -----> Kernel Core (11 Hook / Context / Action / Reload)
  service calls      <-----------> Core Services (已有服务 + 最小能力扩展)
  Log/Trace/Metrics  --- batch ---> Telemetry (v1.4)
  State read/write  <-----------> scoped State (复用 Redis/PG 实现)
                                     |
Web read-only display <---------- management query / RBAC
                                     |
                       Config snapshot / Metrics / published State
```

Kernel Core 负责权威生命周期、执行链、权限、资源释放和发布；Core Services 负责可复用、受控的基础服务。组件负责灰度阶段判断、样本规则、业务指标和展示声明，不将灰度、缓存或其他组件的私有逻辑写进 Kernel。上述为逻辑边界，不新增独立进程或微服务。

- 优先盘点并复用当前 Identity、Models/Catalog、Quota、Usage、Cancel、State、Log、Trace、Metrics 等服务及既有授权策略。SDK 只暴露本组件获批且确有用例的操作；列举的能力不是要求开发一个新万能 SDK，也不允许伪造使用量、任意改变身份或发起未授权取消。
- 服务契约声明稳定能力名、兼容版本、请求/结果、作用域、期限与错误语义（复用当前协议握手/注册结构，不强制新框架）。安装/启用候选时比对宿主支持、Manifest/注册声明、平台批准范围；必需能力缺失拒绝激活，可选能力明确 unsupported，不能降级绕过强制门禁。旧组件无新声明则按既有已批准能力工作，不自动扩大权限。
- 每次 SDK 调用仍校验 Worker/代/实例、可信租户和调用关联、所需权限与资源范围；仅暴露必要数据。组件不能凭自行填写的 tenant ID 或 instance ID 越权。调用在适用生命周期内执行，必要清理、取消、超时、消息大小和反向 RPC 无死锁规则继续有效。无请求的后台业务操作需独立可信实例身份、明确权限和有界生命周期；不允许假造请求上下文，也不要求本轮实现通用后台调度。
- 使用现有受控 State 接口实现实际需要的有限业务读写（例如按 key 读写有界类型化状态、必要条件更新）。Kernel 管理连接池、超时、命名空间和权限；不暴露 Redis 原始命令、PG 原始 SQL、网络或凭证。只为真实状态需求增加操作，不提前建设通用事务 DSL、动态服务发现或万能 RPC。
- 配置和查询不逐次驱动 Hook；日志与普通指标继续异步有界。真正的业务状态写入可返回成功/失败，不得用尽力遥测确认其已持久化。权威额度、计量、关键审计的原门禁不变。

接口仅示意，不冻结 Go 签名或表结构：

```go
// 这些能力由宿主实现，SDK 封装 IPC；ctx 已绑定可信作用域。
ctx.Log.Info("validation started")
ctx.Metrics.Counter("gray_requests").Inc()
// 仅示意有限的受控条件写入；错误必须处理。
err := ctx.State.CompareAndSet("release_view", expectedRevision, nextView)
```

不要求所有组件使用 State、Metrics 或声明 Dashboard。只有声明和批准的能力才对相应 Worker 开放。

## 3. Dashboard Descriptor（D82）

### 3.1 组件包与校验

在现有 Manifest 内嵌 `dashboard`，或引用同一不可变 ZIP 内的描述文件（二选一最小实现；示例内嵌）。描述随制品摘要和版本持久化、校验与分发，复用原制品存储。旧包可无描述；继续自动生成 v1.4 指标页面。新版自定义展示可引用已有指标声明，不重复定义指标口径或采集链。字段名称可按实际工程统一调整，但必须公开、稳定、有文档。

有限声明：descriptor 兼容版本、稳定 widget ID、标题、类型、已声明的只读数据源引用、单位/显示范围/有限状态映射等必要参数。默认按声明顺序展示，响应式布局由 Web 决定，不支持拖拽设计器或任意布局代码。校验 ID 唯一、类型和源匹配、引用存在/获批、数量/深度/长度上限、单位/范围、状态/阶段枚举；不兼容描述明确拒绝或提示未支持，不能默默显示错误数据。描述中的标题/文本按普通文本转义，不执行 HTML、JS、SQL、任意 Redis 命令、表达式、URL 或脚本。新组件无需为每种业务新增前端路由。

### 3.2 通用控件

| type | 数据语义及最小渲染契约 |
|---|---|
| number | 标量值及单位；区分真实 0、未知、无数据 |
| timeseries | 带时间桶的有界序列；复用 v1.4 指标查询与采样/缺失标记 |
| distribution | 有限类别及数值；明确分母、口径、单位；空分母不算 0% |
| table | 已知列/有限类型的行，统一行数和分页限制 |
| progress | 当前值与正的总量/上限，或已声明的百分比；提供实际值、分母、单位及文字说明；未定义分母显示未知，超范围如实标识，视觉宽度可裁剪但不改写数据；进度达 100% 不自动等于业务成功 |
| status | 有限状态值到安全文本/通用样式映射；未知值明确未知，不将缺失/过期显示为正常 |
| steps | 有序有限阶段及状态（pending/running/succeeded/failed/skipped 或等价），显示当前阶段与结果；不驱动工作流、不自动推进业务 |

前四种沿用 D77，不重写现有渲染器。progress/status/steps 是通用只读展示，不是可修改配置的滑块/按钮。必要的数值计算限于显示层比例或已定义指标聚合；复杂业务规则由组件生成结果，不加入表达式引擎。

### 3.3 灰度示例（字段为示意，实际适配原灰度组件）

```yaml
# manifest.yaml（省略原有 metadata / platform / hooks / config_schema）
dashboard:
  version: 1
  widgets:
    - id: target_ratio
      title: 目标灰度比例
      type: progress
      source: {kind: config, ref: target_percent}
      max: 100
      unit: '%'
    - id: observed_ratio
      title: 实际灰度流量比例
      type: progress
      source: {kind: metric, ref: actual_gray_percent}
      max: 100
      unit: '%'
    - id: validation
      title: 验证样本进度
      type: progress
      source: {kind: state, ref: release_view, field: validation}
    - id: release_status
      title: 发布状态
      type: status
      source: {kind: state, ref: release_view, field: status}
    - id: release_steps
      title: 发布阶段
      type: steps
      source: {kind: state, ref: release_view, field: steps}
    - id: traffic
      title: 渠道流量分布
      type: distribution
      source: {kind: metric, ref: channel_requests}
    - id: success_rate
      title: 渠道成功率趋势
      type: timeseries
      source: {kind: metric, ref: success_rate}
```

`source.ref` 仅引用已验证、获准展示的配置字段、指标 ID 或状态投影；`field` 只允许已声明的有限字段访问，不允许任意 JSONPath 或表达式。示例中的指标须另按 D76 定义（实际灰度比例、成功率的统计窗口/分子分母、渠道维度及聚合语义）；不能假定已有该指标。若当前组件无对应状态，不伪造业务阶段或成功率。目标 30%、观测 28.6%、样本 6500/10000=65% 是三个不同概念。

## 4. 数据源、真实状态与查询（D83）

| 来源 | 权威归属 | 展示规则 |
|---|---|---|
| Config | 当前授权的已发布配置修订；明确区分 desired/active/draft | 只允许经 Schema/描述批准的非秘密字段；不能读取凭证引用详情、其他租户或未授权配置；标明所选实例/版本/修订 |
| Metrics | v1.4 普通遥测 | 复用已有查询、时间范围、聚合、维度/版本治理；注明采集窗口、更新时间、采样和已知丢失；无数据或延迟不显示为零/实时真值 |
| State | 组件维护的业务状态，Kernel 受控 State 服务承载 | 只发布明确批准的只读投影，不直接浏览底层 key/表；需要跨副本/重启保持的业务状态使用现有持久化/共享存储；返回状态版本、更新时间、作用域和有效性 |

### 4.1 最小业务状态约定

例如灰度组件可发布一个有限 `release_view` 对象（不规定所有组件必须采用同一业务模型）：

```json
{
  "release_id": "release-42",
  "revision": 7,
  "validation": {"current": 6500, "total": 10000, "unit": "requests"},
  "status": "validating",
  "steps": [
    {"id": "prepare", "label": "准备灰度配置", "status": "succeeded"},
    {"id": "validate", "label": "小流量验证", "status": "running"},
    {"id": "expand", "label": "扩大灰度", "status": "pending"},
    {"id": "finish", "label": "全量切换", "status": "pending"}
  ]
}
```

该对象由组件业务逻辑形成，而不是 Web 从日志或指标猜测。状态的展示字段/类型、允许读取权限和作用域需随描述或现有 State 契约明确声明并在宿主校验；不必增加第二个 Schema 平台，复用已有有限 JSON Schema/类型化描述机制。实例 ID、租户归属、数据源更新时间等可信元信息由宿主绑定/验证；不信任组件自报身份。平台级实例状态不自动开放给租户用户。不得发布原始 Prompt、凭证或敏感业务数据。

对真实发布任务：标识任务/release ID 与配置修订，当前值/分母口径一致，区分采样统计和权威验收结果；新旧 Worker、多副本并发写入需按现有共享状态能力做有界条件更新、原子操作或等价保护，拒绝旧任务/旧修订迟到覆盖新状态。共享计数只按实际业务需求采用已有原子操作及去重契约；普通 Metrics 不升级为权威任务账本。不要求通用任务调度、全局锁或 2PC；若灰度控制逻辑尚未实现，本轮只实现真实可验证的状态展示契约，原灰度 P1 门禁仍有效，不冒充全量灰度控制系统。

### 4.2 统一只读管理查询

运营页读取已批准 descriptor 和已选实例/租户范围内的 Config、Metrics、State 投影，复用管理 API、RBAC 和已有存储查询；后端按 widget/source 的已声明引用查询，不接受浏览器任意 key、SQL、路径或额外字段。可采用一次页面聚合查询或现有等价有界查询，避免每个控件每次刷新调用一个 Worker；查询不依赖 Worker 在线，停用/排空时显示最后有效历史或未知。按需要统一有限轮询与取消（页面离开停止刷新），不强制 WebSocket/SSE 新通道。限制时间范围、页数、维度基数、查询/刷新频率及返回体积；源故障显示不可用，不阻塞推理链路。不同源可能异步更新，分别展示来源时间/修订，不宣称三个源为同一原子实时快照；必要的一致业务视图由单个状态对象提供。

当前运营页继续支持版本/实例/时间/权限筛选；旧版本描述随制品及历史保留周期可查，旧指标不被新描述错误解释。State 当前视图不伪造历史趋势；未要求新增全量状态历史库。未声明 Dashboard 的 v1.4 组件保留原统计自动展示，旧组件无需修改。组件日志与 Gateway Trace 的分层/关联继续适用。

### 4.3 管理控制与展示隔离

progress/status/steps 只读，不触发 Reload，不直接改变目标渠道权重。更改实际配置、启停、发布/回滚沿用原管理权限、校验、审计与唯一原子 Reload。组件按原授权 Hook 决定请求级路由，不凭 State 绕过最终目标/额度/安全门禁。若未来需要自动推进灰度并修改全局配置，必须复用已授权发布入口并满足原确认策略；本轮不授权自主发布、不增加自定义按钮/操作 DSL 或工作流引擎。PG/State 故障对真实灰度策略的影响按原安全业务契约处理，不能因为展示降级就宣告发布成功。

## 5. Reload 与多副本兼容

- Dashboard、状态字段契约及指标定义属于版本化制品描述；导入/候选校验失败不影响当前有效代。改变已发布描述需要新制品版本，不能静默改同摘要。普通查询、指标上报、进度更新不重编 Pipeline、不启动 Worker、不发布活动快照。
- 旧请求/旧 Worker 继续使用原代与获准的能力；历史展示按原描述、租户和语义归属。Master 先支持新 SDK 能力/描述，再按已批准范围迁移组件；协议/服务不兼容拒绝候选。回滚不得恢复已撤权能力，若新版业务状态格式不兼容则明确迁移/兼容限制，不能让旧 Worker 静默误读。
- 多 Pod 共用批准的描述与持久/共享业务状态；保留普通短时版本差异、最终收敛、各自本地 Reload。状态更新必须遵守任务身份与修订，避免迟到覆盖；不把局部 Worker gauge 直接当全局发布进度。新副本或 Worker 重启后读取正确共享状态，不能默认把进度清零。无跨 Pod 组件 IPC、共享内存或新协调平台。

## 6. 增量实施计划（W0–W4）

| 阶段 | 交付和验证 |
|---|---|
| W0 基线盘点 | 审查现有 SDK/Core Services、能力握手、State、制品、指标、UI/灰度实现及测试；保护工作树。确定可复用接口、现有灰度真实状态及当前性能基线。 |
| W1 能力及描述 | 复用/补齐版本化服务声明、授权与状态投影；定义最小 Dashboard 描述、验证器、历史版本与包同步；独立 ZIP 候选测试。 |
| W2 查询与渲染 | 统一受控只读查询，支持 Config/Metrics/State；在现有运营页增加 progress/status/steps，保留四类既有控件；真实浏览器测试错误/空值/刷新/权限。 |
| W3 业务纵向闭环 | 使用陌生独立组件及灰度场景（真实组件若可用，否则明确标识测试组件），验证目标、观测比例、样本进度、状态与阶段互不混淆，状态重启/多副本/旧代写入及原发布路径。 |
| W4 回归与性能 | 全部适用历史门禁、新增 A15-01–06、性能与查询过载/故障注入；交付 SDK/Manifest 示例、文档、真实 Web、功能/安全/性能/故障报告。 |

顺序可按实际依赖及证据调整。v1.4 未完成则按 UPGRADE_FROM_V1.3.md 的 V0–V5 补齐前置能力；已验收功能不重复开发。不要求完整灰度自动化系统才可验证通用显示能力；但测试组件不能替代原产品真实灰度验收。

## 7. 新增验收门禁 A15-01–06

| ID | 验收与真实证据 |
|---|---|
| A15-01 SDK/Core Services | 在实际 Gateway/Worker 进程验证能力版本匹配、必需/可选服务、旧组件兼容、无权限调用/伪造身份拒绝、状态条件写入错误处理；新服务不改 11 Hook/Action，不暴露原始 SQL/Redis。Gateway 升级和组件 Reload 的边界明确。 |
| A15-02 自描述与通用 Web | Gateway 启动后独立开发此前不存在的 ZIP，声明七种控件（可复用旧组件覆盖前四种），导入、配置、发布后在实际 Web 展示；不修改 Gateway 源码、专用前端或重启 Gateway。旧无描述包仍显示既有统计。验证恶意/未知引用、类型、范围、数量、HTML/JS/SQL 注入及不兼容版本。 |
| A15-03 三类数据源及安全 | 实际后端查询 Config/Metrics/State，只读且按授权组件/实例/租户/字段过滤；秘密、任意 key/SQL/额外字段及越权历史请求拒绝；验证真实零与缺失、过期、失败、采样、时间/版本差异、分母为零及越界值，显示正确口径。 |
| A15-04 灰度与状态一致性 | 用确定性流量/状态测试目标比例、实际比例和样本进度分别更新；阶段、成功/失败状态正确，100% 样本不自动宣告发布成功；真实共享状态重启/双副本及旧任务迟到更新不覆盖新状态；实际全局配置修改必须经现有授权、校验、审计、Reload。记录真实状态和请求结果，mock 不替代原业务验收。 |
| A15-05 Reload 与兼容 | 两版本 Worker 候选校验、旧请求/旧指标/描述归属、回滚、卸载及多副本获取相同描述摘要；查询和普通进度更新不触发快照编译或 Worker 初始化；候选失败旧版继续，State 兼容/迁移失败明确拒绝或受控处理，历史/最后有效视图不冒充实时。 |
| A15-06 故障、性能与交付 | 多用户刷新、PG/State/查询故障、恶意大描述/高基数及长 SSE 并发，验证有界查询/资源、页面降级与推理不受普通展示故障影响，真实业务状态失败遵循原策略；对比开启/关闭查询的延迟、吞吐、CPU/RSS、IPC、PG 压力、错误与查询耗时，复跑原候选性能门禁。Go build/test/race、真实浏览器/API、独立 ZIP、SDK/描述/迁移手册及原 A12/A13/A14 和其他适用历史门禁均保留。 |

保存代码/配置/制品版本、测试环境、命令、原始输出、真实页面/接口结果及限制。性能阈值沿用既有候选基准；查询刷新、描述大小、状态容量及超时等有限默认值由实际测试确定，不编造生产 SLA。未执行或环境不足必须标记未验收。

## 8. 明确不做

不新增 Hook、第二套 Reload、独立 Stats/Progress/Dashboard Service、任意 SQL/Redis/JS/HTML、动态前端上传、自定义业务操作 DSL、通用工作流、全量 State 历史数据库、复杂表达式、实时推送新通道、新中间件或共享内存。复用现有 Core Services 和 v1.4 遥测。新增服务能力按真实需求逐步扩展，不构建任意服务注册框架。

## 9. Antigravity / Codex 增量启动 Prompt

你负责在当前 LLM Gateway 工程中实现本文件 D81–D83。先阅读本文件；若有新版 SPEC.md / ACCEPTANCE.md，以其为完整产品和验收规范。D01–D80 未变化的要求继续有效。先检查 Git、实际代码、SDK/IPC、State、遥测、Manifest、Web 与灰度实现，保护用户修改，记录已有基线和缺口，不重写项目。按 W0–W4 执行；若 v1.4 或之前的基线缺失，依据相应增量文档最小补齐并回归。

扩展 Core Services 的版本化受控 SDK 能力，保留 Kernel 生命周期及唯一 Reload。实现可选 Dashboard Descriptor、七类通用展示、Config/Metrics/State 授权只读查询和真实灰度进度/状态/阶段展示，区分目标配置、普通观测与权威业务状态。配置发布仍走原授权、校验、审计和 Reload。不能新增独立 Progress/Stats 服务、任意查询/前端代码、通用工作流或新中间件。普通组件安装不要求修改 Gateway/前端；首次宿主能力升级正常发布。

使用 Loop 心流持续自主推进：自检目标/边界/环境 → 选择最小下一步 → 实现 → 运行真实测试 → 观察/修复 → 独立复验 → 记录证据及下一步。维护 PROGRESS.md 或等价可恢复记录，执行 A15-01–06 与所有适用历史门禁。先做独立组件纵向验证，再完善状态、权限、兼容、故障及性能。不要停在计划、截图或假接口，不伪造证据。关键产品/安全冲突、真实付费或外部凭证、不可逆操作需人工确认；外部阻塞先完成独立项，三次实质尝试无进展后换路径或报告阻塞。全部适用门禁真实通过才 SUCCESS；BLOCKED/INTERRUPTED 时保留检查点和未验收项。最终交付代码、SDK/独立 ZIP 示例、可操作 Web、真实功能/性能/安全/故障报告及运维/回滚说明。
