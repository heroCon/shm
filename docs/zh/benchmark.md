# 性能

数字来自这台 4 vCPU 的虚拟机，只说明相对变化，不代表裸机。复现：

```bash
cmake -S . -B build-rel -DCMAKE_BUILD_TYPE=Release -DSHM_PUBSUB_BUILD_BENCHMARKS=ON
cmake --build build-rel -j --target throughput_benchmark latency_benchmark control_path_benchmark
./build-rel/throughput_benchmark 1 200000 64
./build-rel/latency_benchmark 2000 64 futex
```

`throughput_benchmark` 接受位置参数 `[订阅者] [消息数] [字节]`，以及 `--publishers`、`--batch`、`--no-timestamps`、`--idle`。

0.4 相对 0.3：忙等读者下的吞吐大约翻倍（1 个订阅者约 2.32M 到 4.44M 消息/秒，2 个订阅者约 1.38M 到 3.36M，中位数，12 次交错运行）。延迟中位数仍在约 4 微秒。端点构造从随池子变大变成大约 2.7 微秒。批量和关掉时间戳在这台机器上落在噪声里。两个发布者同时对满队列做 drop-oldest 时，总吞吐仍由队列位置上的竞争决定，没有提高。

`scripts/compare-bench.sh` 跑本库的延迟基准，并在设置了 `ICEORYX2_PUBSUB` 或 `ECAL_LATENCY` 时附上那两个程序的输出。这台 4 vCPU 虚拟机上，2000 次 64 字节 futex 投递的 p50 是 3.937 微秒，p99 是 5.245 微秒（`docs/comparison-vm.csv`）。iceoryx2 和 eCAL 当时没有安装。

`collect_idle_benchmark [迭代次数] [订阅者数]` 测量一次无事可做的 `collect_garbage()`：没有死亡端点、没有停放的持有、没有等待者、没有待修复请求，订阅者数为 0 到 16。输出 `subscribers,iterations,ns_per_call`。循环期间 topic 一直存活，`self_heal` 关闭，所以被测量的调用是唯一会运行的维护操作。

## 比较多个版本：`scripts/compare-commits.sh`

`scripts/compare-commits.sh [选项] REPO OUT_DIR BASELINE CANDIDATE [CANDIDATE...]`
在同一台机器上测量一个或多个候选版本相对基线的性能，并给出严格判定。每次运行都在独立的全新构建目录（`OUT_DIR/build.<随机>/bin/`）里重新编译，绝不复用旧二进制。所有 benchmark 都使用对应版本自己的源码和 `include/`、相同编译器与参数编译（`CXX` 默认 `g++`，`CXXFLAGS` 默认 `-O3 -DNDEBUG -std=c++11 -pthread -lrt`）；`collect_idle_benchmark.cpp` 取自脚本所在检出目录并针对各版本头文件编译。编译并行、测量严格串行，装有 `taskset` 时绑核，每轮轮换版本顺序（`ROUNDS` 默认 30）。

### 运行模式与历史版本隔离

- `--formal`（默认）：正式验收模式。要求仓库工作区干净且所有版本参数均为可追溯的 git 提交 SHA；传目录路径或存在未提交改动时直接以退出码 `3`（`ERROR`）拒绝。
- `--diagnostic`：显式诊断（非验收）模式。允许目录路径与 dirty 工作区；所有输出（`summary.txt`、`verdict.json`、标准输出）永久标注 `NON-ACCEPTANCE / DIAGNOSTIC`。
- `--reference REV`（可重复）：添加历史参考版本。正常测量并展示结果，但从候选版本的总判定中隔离，历史版本的回退或缺失不会导致候选版本判为 `FAIL` 或 `INVALID`。

```bash
# 裸机正式验收（干净工作区，已提交 SHA）：
scripts/compare-commits.sh --formal . /tmp/perf <baseline_sha> <candidate_sha>

# 附带历史参考版本（不参与总判定）：
scripts/compare-commits.sh --formal --reference 34819ad --reference aaa6633 \
  . /tmp/perf <baseline_sha> <candidate_sha>

# 工作区快速诊断（非验收）：
ROUNDS=2 scripts/compare-commits.sh --diagnostic . /tmp/smoke 2addcb4 .
```

### 指标与门槛

| 指标 | 命令 | 角色 / 门槛 |
|---|---|---|
| 空 take | `empty_take_benchmark 2000000` | 设门槛，≤ 5% |
| 控制面 ctor/dtor、`recover()` | `control_path_benchmark`（default 配置行） | 设门槛，≤ 5% |
| 吞吐（越高越好，按下降计算） | `throughput_benchmark 1 1000000 64`、`4 1000000 64`、`1 1000000 4000`、`4 1000000 4000`、`2 1000000 64 --publishers 2 --batch 2` | 设门槛，下降 ≤ 5% |
| 延迟 p50 | `latency_benchmark 20000 64 futex` 与 `spin`，绑核 | 设门槛，≤ 5% |
| 空闲 collect | `collect_idle_benchmark`（0、1、16 个订阅者；迭代次数在基线上校准到约 60 ms） | 设门槛，增量 ≤ max(基线中位数的 5%, 25 ns) |
| 延迟 p99 | 同上 | `REPORT`（仅报告，不设门槛） |
| 控制面 collect | `control_path_benchmark` 的 `collect_garbage_us` | `OBSERVE`（观察指标，暂不参与正式 A/A 与回退门槛；见下） |

`control_collect_us` 保留为观察指标（`OBSERVE`），暂不参与正式 A/A 与回退门槛：`control_path_benchmark` 只在杀掉一个订阅者后调用一次 `collect_garbage()`，单次测量受系统调用与回收抖动支配，噪声远大于几十纳秒级别的 fence 变化，而空闲路径的重复测量已由 `collect_idle_benchmark` 承担。后续改进方式是在 `control_path_benchmark` 中改为多次重复并取 N 次调用的中位数，待稳定性达标后再重新纳入正式门槛。此调整**不追溯修改**此前在共享虚拟机上得到的两组 `INVALID` 结论（那两组运行在其他多个正式指标上同样超出 2% 的 A/A 门槛）。

### 总判定、退出码与溯源记录

脚本总会加入基线的第二次独立编译作为 A/A 对照（`<基线>-AA`）。必测指标缺失、样本不足（`< ROUNDS`）、`NaN`/`Inf`、非正基线以及测量失败均不得静默通过。

总判定与退出码严格按优先级 **`ERROR (3) > INVALID (2) > FAIL (1) > PASS (0)`** 执行：

| 判定 | 退出码 | 含义 |
|---|---|---|
| `PASS` | `0` | 数据有效、所有设门槛指标的 A/A 偏差 ≤ `AA_MAX`（默认 2%），且候选版本所有设门槛指标满足门槛。 |
| `FAIL` | `1` | 数据有效且 A/A 合格，但候选版本至少有一项设门槛指标出现超限回退。 |
| `INVALID` | `2` | 设门槛指标的 A/A 偏差超过 `AA_MAX`，或必测数据缺失 / 样本不足 / `NaN` / `Inf` / 基线非法。 |
| `ERROR` | `3` | 参数、git、`--formal` 模式下的 dirty 工作区、编译、benchmark 运行或解析异常。 |

`OUT_DIR` 下生成：`provenance.json`（运行模式、基线/候选/参考提交 SHA、编译器及版本、编译参数、独立构建目录、各二进制 SHA-256、主机/内核/CPU/虚拟机检测环境）、`raw_runs.txt`、`raw.csv`、`summary.txt`、`summary.csv` 与 `verdict.json`。自动化单元测试位于 `tests/compare_commits_test.py`（已注册为 CTest 的 `compare_commits_test`），离线覆盖全部判定状态、退出码、优先级、旧二进制防复用、dirty 拒绝与历史版本隔离。

### 0.4 唤醒 fence 性能评估状态

请严格区分以下三个层面：

1. **结构性优化**：`wake_after_recovery()` 将每次调用的 `seq_cst` fence 数量从"每个 wake word 一次"减少为"函数开头一次"（内存序证明见 [无锁设计](lock-free-design.md)）。
2. **共享虚拟机实测结果（`INVALID`）**：此前在共享虚拟机上收集的两组 30 轮 x86 数据，因多项设门槛指标的 A/A 对照超过 2%，已统一标记为 **`INVALID`**。原始数据仅保留作为诊断证据，不得用于正式性能验收，亦不得据此宣称性能提升或已证明无性能回退。
3. **正式验收结论**：**待完成（pending）**——需在安静的 x86_64 与 AArch64 裸机环境上，以 `--formal` 模式对已提交的候选 SHA 重新运行并通过 A/A 校准（≤ 2%）。
