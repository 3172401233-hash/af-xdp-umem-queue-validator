# AF_XDP UMEM Queue Generation Ownership Validator

这是一个仅使用 Python 标准库的确定性验证器和参考状态机，用来复现并证明共享 UMEM
在多接收队列、XDP 程序热替换、队列重建和描述符环扩缩期间的帧所有权不变量。

它不是内核驱动补丁，而是把真实 AF_XDP 数据路径中最容易出错的所有权关系抽象为可执行
模型：`UMEM frame -> fill/rx/tx/completion ring -> generation/queue/lease token`，
并用独立轨迹审计器、31 个 `unittest` 和 50,000 包 SLO 双跑进行回归。

## 核心保证

- 每个 UMEM 帧在任一时刻只有一个状态、一个队列代次和一个有效 lease token。
- fill ring 中的帧不能直接分配给 TX；completion 未回收的帧不能复用；错代次、错队列或
  错 token 的归还会被拒绝且不修改状态。
- 新代次先构建新队列/规则/环并预留真实内存；任一校验或预算失败都返回
  `committed=false`，活动代次和旧规则保持不变。
- 提交前排空旧代次的 RX/TX/completion 引用，回收旧 fill 帧，然后原子切换活动代次并
  回填新 fill ring；旧环预算在提交后释放。
- 旧决策事件在 `GENERATION_COMMIT` 后被轨迹审计器标记为
  `STALE_GENERATION_DECISION`；错环、重复复用、环容量越界和完成环滞留都有独立错误码。
- UMEM 字节、环字节、待释放引用数和待释放字节均有硬上限；预算同时记录当前值和峰值。
- SLO 场景确定性检查切换时间 `< 1s`、吞吐比 `>= 0.80`、丢包率 `< 0.0001`、
  P99 比值 `<= 1.10`，并验证未改变规则的 `q-vni-200` 持续转发 12,500 包。

## 快速运行

```bash
./run_checks.sh
```

该脚本依次执行：

```bash
python3 -m compileall -q af_xdp_umem_validator tests run_acceptance.py
python3 -m unittest discover -s tests -v
python3 run_acceptance.py --strict
```

单独运行验收并生成 `artifacts/af-xdp-acceptance-report.json`：

```bash
python3 run_acceptance.py
python3 -m af_xdp_umem_validator --strict
python3 -m af_xdp_umem_validator --no-write
```

只跑测试：

```bash
python3 -m unittest discover -s tests -v
```

## 目录结构

```text
af_xdp_umem_validator/
  errors.py        # 不变量、环满、内存上限和代次围栏异常
  models.py        # QueueConfig、RedirectRule、Packet、Decision、SwitchResult、审计问题
  rings.py         # 有界 FIFO 描述符环、容量和预留字节
  memory.py        # UMEM/ring/pending reference 硬预算与峰值
  ownership.py     # FrameRegistry：帧状态机、代次/队列/token 校验
  trace.py         # TraceRecorder 和独立 TraceAuditor
  plane.py         # UmemPlane：收发路径、TX/completion、原子代次切换
  scenarios.py     # ownership drill 与 backpressure drill
  simulation.py    # 50k 包 baseline/switched 确定性 SLO 模型
  acceptance.py    # 报告组装、阈值判定和 CLI
tests/
  test_frame_ownership.py
  test_generation_switch.py
  test_rings_and_memory.py
  test_trace_auditor.py
  test_drills_and_limits.py
  test_concurrent_and_random.py
  test_slo_acceptance.py
run_acceptance.py  # 验收脚本入口
run_checks.sh      # 编译 + 31 个测试 + 严格验收
```

## 切换事务顺序

`UmemPlane.switch_generation()` 的关键顺序如下：

1. 在锁内构建新 `GenerationRuntime`，校验队列 ID、规则引用和环容量。
2. 为新环预留 `MemoryBudget`；失败时丢弃暂存代次并返回回滚原因，活动代次不变。
3. 排空旧代次：
   - 解析尚未回收的 RX lease，并按原队列/代次归还 fill；
   - 将旧 TX ring 中的描述符推进到 completion；
   - 回收 completion ring，释放 pending reference；必要时把帧放回旧 fill。
4. 弹出并核销旧 fill ring 中的全部帧，使它们回到全局 FREE 池。
5. 校验注册表没有双重所有权或遗漏的自由帧。
6. 原子替换 `plane.active`，记录 `GENERATION_COMMIT`，再按新队列容量回填 fill。
7. 释放旧环内存预算并返回包含排空/回收/回填计数的 `SwitchResult`。

因为切换全程持有同一把可重入锁，并发收发不会插入半切换状态；线程测试另外用 4 个工作
线程和随机混合操作验证锁与状态机。

## 对抗演练

`run_ownership_drill()` 使用 64 个 UMEM 帧、两个租户队列和两代规则：

- 旧规则中 `q-a/100 -> 201`、`q-b/200 -> 999`；
- 4 个旧 `q-b` 包保留旧重定向目标 `999`，另有 4 个 TX/completion 引用；
- 新规则中 `q-a/100 -> 102@v2`、`q-b/200 -> 201@v2`；
- 切换后 32 帧位于新 fill ring，32 帧为 FREE，旧引用全部归零，轨迹审计无问题。

`run_backpressure_drill()` 使用 32 帧和容量为 4 的 completion ring：

- 第一批 4 个 completion 填满后被回收并回填；
- 第二批 4 个 completion 在切换前滞留；
- 安全切换必须回收这 4 个 completion、回收旧 fill 的 8 帧并回填新 fill；
- 最终 8 帧在 fill、24 帧 FREE，`blocked_completions=0`。

## 报告指标

验收报告顶层包含：

- `ownership_drill`：所有权、旧规则排空、切换计数、审计和预算峰值；
- `backpressure_drill`：完成环反压、滞留回收和内存预算；
- `slo.details.baseline` / `slo.details.switched`：各队列转发分布、延迟、吞吐、
  丢包和内存用量；
- `slo.checks`：六项硬性 SLO/安全检查；
- `slo.metrics`：比值、丢包率、切换耗时和峰值内存。

最近一次 `./run_checks.sh` 的结果为 31 个测试全部通过，严格验收输出 `overall: PASS`。
具体数值以本机重新生成的 `artifacts/af-xdp-acceptance-report.json` 为准；该目录是本地
验收产物，平台提交代码时按仓库约定排除 `artifacts/`。

## 映射到真实 AF_XDP 实现

- 在共享 UMEM 之上维护全局帧表，记录 `frame_id -> generation/queue/token/state`，
  不要只依赖 ring 中的地址。
- 每个 ring 条目携带不可复用的 lease token；内核 completion 回收前，帧不得进入 fill 或
  TX 分配池。
- XDP 程序和规则表使用代次指针与 RCU/quiescent barrier；提交新代次后，旧程序只能完成
  已经进入其处理路径的引用，不能再发布新的重定向结果。
- 队列重建和 ring 扩缩采用 staging：新 ring/规则/预算全部就绪后再切换；失败保持旧代次。
- 背压时先暂停对应 TX/RX 准入并轮询 completion；切换路径必须显式 drain completion，
  不能直接丢弃旧 ring。
- 所有用户态缓冲按对象数和字节数设置硬上限；接近上限时通过反压而非无限排队保护内存。
