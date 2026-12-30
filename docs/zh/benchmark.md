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
在同一台机器上测量一个或多个候选版本相对基线的性能，并按 **Gate v3** 判定是否回退。

| 脚本 | 用途 |
|---|---|
| `scripts/perf-env-check.sh` | 检查机器是否适合测量，并推荐绑核方案 |
| `scripts/compare-commits.sh` | 编译、测量、记录溯源信息、给出判定 |
| `scripts/perf_verdict.py` | 判定引擎，判定规则只在这里实现 |
| `scripts/analyze-perf.py` | 按 Gate v3 重新分析已有数据，仅供诊断 |

```bash
# 1. 检查机器，输出警告和绑核建议。
scripts/perf-env-check.sh

# 2. 在安静的裸机上、干净的检出目录中做正式验收。
CPU=2 SUB_CPU=4 ALL_CPUS=0,2,4,6,8,10 \
  scripts/compare-commits.sh . /tmp/perf <baseline_sha> <candidate_sha>

# 3. 仅当判定为 INCONCLUSIVE 时：总轮数加到 60，再到 90。
scripts/compare-commits.sh --extend-dir /tmp/perf --target-rounds 60

# 对工作区做诊断测量，并附带一个历史参考版本。
ROUNDS=6 scripts/compare-commits.sh --diagnostic --reference 34819ad . /tmp/smoke 2addcb4 .
```

### 编译与测量

- 每个版本都编译到全新的 `OUT_DIR/build.<随机>/bin/`，编译器和参数相同（`CXX` 默认 `g++`，`CXXFLAGS` 默认 `-O3 -DNDEBUG -std=c++11 -pthread -lrt`），使用该版本自己的源码和 `include/`。只有 `collect_idle_benchmark.cpp` 取自脚本所在的检出目录。
- 脚本自动加入 **A/A 对照**：基线的第二次独立编译，标记为 `<基线>-AA`。
- 先运行 `WARMUP_ROUNDS`（默认 1）轮预热，结果丢弃。
- **版本顺序均衡且随机**。三个版本时，每 6 轮为一块，恰好是全部 6 种顺序的一次随机排列，因此每个版本排在第一、第二、第三位的次数相同；版本更多时使用随机化的拉丁方。顺序由 `ORDER_SEED`（默认 20261230）决定，种子和生成的 `round_schedule` 都会记录。
- 测量严格串行。`CPU` 用于单线程基准，`CPU` 与 `SUB_CPU` 用于延迟基准的两个进程，`ALL_CPUS`（默认为全部允许的 CPU）用于多线程基准。

### 正式模式与诊断模式

默认是 `--formal`，只接受以提交形式给出的基线和候选版本，外加自动生成的 A/A 对照。以下情况一律报错（退出码 3）：仓库或测量脚本有未提交的改动、用目录代替提交、`--reference`、`--only-metrics`、`ROUNDS` 小于 30、`BOOTSTRAP_RESAMPLES` 小于 10000、`WARMUP_ROUNDS` 小于 1、设置任何门槛变量，以及 `OUT_DIR` 中已有 `verdict.json`。判定引擎会再次检查记录下来的配置，因此用其他设置或在 Gate v3 之前采集的数据，无法通过重新分析得到验收结论。

`--diagnostic` 允许以上全部做法，包括修改门槛 `AA_IDEAL_PCT`、`AA_INVALID_PCT`、`AA_IDLE_NS`、`REGRESS_PCT` 和 `IDLE_REGRESS_NS`。其输出永久标注 `NON-ACCEPTANCE / DIAGNOSTIC`，`formal_acceptance` 始终为 `false`。用 `--reference` 加入的版本会被测量和展示，但它们的回退、缺失和失败都不影响判定。

### 指标

| 指标 | 命令 | 并发数 | 角色 |
|---|---|---|---|
| `empty_take_ns` | `empty_take_benchmark 2000000` | 1 | 设门槛，5% |
| `control_ctor_dtor_us`、`control_recover_us` | `control_path_benchmark` 的 default 配置行 | 1 | 设门槛，5% |
| `throughput_1p_1s_{64,4000}B` | `throughput_benchmark 1 1000000 {64,4000}` | 2 | 设门槛，5% |
| `throughput_1p_4s_{64,4000}B` | `throughput_benchmark 4 1000000 {64,4000}` | 5 | 设门槛，5% |
| `throughput_4p_4s_{64,4000}B` | 同上，加 `--publishers 4` | 8 | 设门槛，5% |
| `throughput_2p_2s_64B_batch2` | `throughput_benchmark 2 1000000 64 --publishers 2 --batch 2` | 4 | 设门槛，5% |
| `latency_{futex,spin}_p50_us` | `latency_benchmark 20000 64 {futex,spin}` | 2 | 设门槛，5% |
| `collect_idle_{0,1,16}_ns` | `collect_idle_benchmark`，每次约 60 ms | 1 | 设门槛，max(5%, 25 ns) |
| `latency_{futex,spin}_{p99,p999,max}_us` | 同一次延迟测量 | 2 | `REPORT_ONLY`（仅报告） |
| `control_collect_us` | 同一次控制面测量 | 1 | `OBSERVE`（仅观察） |

- **v3 改名**：v3 之前叫 `4p_4s` 的测量实际只有一个发布者。同样的负载现在叫 `1p_4s`，而 `4p_4s` 真正运行四个发布者。脚本会核对基准程序输出的发布者和订阅者数量，与指标不符即为 `ERROR`。
- **吞吐**以 `publish_per_sec` 设门槛，同时报告 `delivered_per_sec`（`delivered / seconds`）、`delivery_ratio`（`delivered / (messages * subscribers)`）、`partial` 和 `retries`。只要有一个订阅者收到，一次发布就计数，所以发布速率上升而投递比例下降并不是提升。
- **尾延迟**（p99、p99.9、max）单独成节，不设门槛。
- **`control_collect_us`** 不参与 A/A 和 A/B：`control_path_benchmark` 在杀掉一个订阅者后只调用一次 `collect_garbage()`，这种以系统调用为主的单次测量，噪声远大于要分辨的差异。要重新设门槛，须先改为多次重复取中位数。

不设门槛的数值同样必须存在且为有限值。

### Gate v3 判定规则

**A/A 可重复性**比较基线与其第二次编译的中位数：

| 状态 | 数据面与控制面 | 空闲 collect | 后果 |
|---|---|---|---|
| `IDEAL` | 不超过 2% | 不超过 max(2%, 10 ns) | 由 A/B 判定 |
| `CONDITIONAL` | 大于 2%，不超过 5% | 不超过 max(5%, 10 ns) | 同样由 A/B 判定，并在报告中列出 |
| `INVALID` | 大于 5% | 大于 max(5%, 10 ns) | 该指标不作判定；改善环境后重测 |

**A/B** 使用配对 bootstrap。基线第 *r* 轮与候选第 *r* 轮配成一对，对整对数据做有放回重采样（`BOOTSTRAP_RESAMPLES`，默认值和正式模式下限均为 10000；`BOOTSTRAP_SEED` 默认 20261230，会被记录），每次重采样得到两个中位数之间的一个差值，其 2.5 和 97.5 百分位数构成 95% 置信区间。绝不把两个版本各自的置信区间当作差值的区间。A/A 也报告同样的区间，仅供参考。

一切都按**回退方向**判定，正值表示变差：时间类为 `(候选 - 基线) / 基线`，吞吐为 `(基线 - 候选) / 基线`。空闲 collect 则在每次重采样中计算超出允许增量的部分：`(候选 - 基线) - max(基线的 5%, 25 ns)`。

| 指标判定 | 数据面与控制面 | 空闲 collect |
|---|---|---|
| `PASS` | 区间上界 ≤ 5% | 超出量的上界 ≤ 0 |
| `FAIL` | 区间下界 > 5% | 超出量的下界 > 0 |
| `INCONCLUSIVE` | 区间跨过门槛 | 区间跨过 0 |

**总判定**取最严重的一项，优先级为 `ERROR > INVALID > FAIL > INCONCLUSIVE > PASS`：

| 判定 | 退出码 | 含义 |
|---|---|---|
| `PASS` | 0 | 所有候选版本的所有设门槛指标都通过。 |
| `FAIL` | 1 | 有设门槛指标的回退超过门槛。 |
| `INVALID` | 2 | A/A 偏差过大；缺少指标或轮次；出现 `NaN`、无穷、负值或零；正式模式下缺少提交 SHA 或二进制哈希。 |
| `ERROR` | 3 | 参数、git、编译、基准运行或解析错误；发布者或订阅者数量不符；改动了锁定的设置。 |
| `INCONCLUSIVE` | 4 | 数据有效，但不足以得出结论。 |

只有正式模式且判定为 `PASS` 时，`formal_acceptance` 才为 `true`。

### 追加轮次：30、60、90

`INCONCLUSIVE` 的唯一处理办法是这里预先规定的追加方案：总轮数先到 60，再到 90。`--extend-dir DIR --target-rounds N` 用相同的二进制、设置和顺序种子，把新轮次追加到同一个 `raw_runs.txt`，然后对全部轮次一起判定。如果二进制与记录的 SHA-256 不符、提交不存在、设置不同，或（正式模式下）测量脚本或机器有变化，脚本会拒绝执行。之前的判定保存为 `verdict_round<N>.json`，并记录在 `provenance.json` 的 `escalations` 中。新轮次全部测完后才会追加，因此中途打断不会改变任何内容。

到 90 轮仍为 `INCONCLUSIVE` 则不予验收。不要为了得到更好的结果而给 `FAIL` 追加轮次：脚本会发出警告，并记录追加前的判定。

### 超额订阅

指标的并发数大于 `environment.cpu_count`（即 `ALL_CPUS` 中的 CPU 数）时，视为超额订阅，结果中也包含了调度器的影响。这些指标仍计入总判定，但 `summary.txt` 会单独列出，`verdict.json` 也分别给出 `non_oversubscribed_verdict` 和 `oversubscribed_verdict`。

### 环境检查：`scripts/perf-env-check.sh`

脚本报告 CPU 拓扑、P/E 核或大小核容量、SMT 兄弟线程、cpufreq、睿频、供电、温度、负载、中断、虚拟化和允许使用的 CPU。遇到电池供电、调速器不是 `performance`、负载或温度过高、虚拟机、所选 CPU 含 SMT 兄弟线程、混用不同类型的核心以及超额订阅时会发出警告，并从同一类型的不同物理核中推荐 `CPU`、`SUB_CPU` 和 `ALL_CPUS`。相邻编号的 CPU 往往是 SMT 兄弟线程或不同类型的核心，所以 `compare-commits.sh` 的默认值（前两个允许的 CPU）通常不是最佳选择。`--json` 输出机器可读的完整结果，`compare-commits.sh` 会把它存入 `provenance.json`。

### 输出文件

| `OUT_DIR` 中的文件 | 内容 |
|---|---|
| `provenance.json` | 提交、二进制与测量脚本的 SHA-256、编译器和参数、种子、轮次顺序、判定规则、追加记录、环境 |
| `raw_runs.txt`、`raw.csv` | 基准程序原始输出；逐轮解析后的数值 |
| `summary.txt`、`summary.csv` | 供人阅读的报告；按指标和版本列出的同样内容 |
| `verdict.json` | 判定、原因，以及每个指标的 A/A 与 A/B 结果 |

已有的 `verdict.json` 不会被悄悄覆盖：`perf_verdict.py` 和 `--analyze-only` 需要显式加 `--overwrite-verdict`。

### 重新分析已有数据：`scripts/analyze-perf.py`

`scripts/analyze-perf.py DATA_DIR` 按 Gate v3 分析已有数据，结果写入 `DATA_DIR/analysis-v3`，不改动原来的判定，并且始终标注 `NON-ACCEPTANCE / DIAGNOSTIC`。v3 之前的数据需要加 `--legacy-v2-raw`，把名称有误的 `4p_4s` 当作 `1p_4s` 读取。这类数据没有真正的 4P4S 测量，版本顺序只是轮换而非随机，没有预热，也没有顺序种子；报告会列出这些局限。

测量脚本的离线测试位于 `tests/compare_commits_test.py`（CTest 名称 `compare_commits_test`）。

### 0.4 唤醒 fence 性能评估状态

1. **结构性优化**：`wake_after_recovery()` 将每次调用的 `seq_cst` fence 数量从"每个 wake word 一次"减少为"函数开头一次"（内存序证明见 [无锁设计](lock-free-design.md)）。
2. **已有测量均为 `INVALID`**。PR-0.7 在 ARM（Semidrive D9 开发板）和 x86（i9-13900H）上的两次运行（各 30 轮，基线 `2addcb4`，候选 `e02e207`）按运行当时的规则判为 `INVALID`，**现在仍然是 `INVALID`**。Gate v3 不追溯适用于它们。可以为诊断目的重新分析，但无论结果如何都不能作为验收证据。更早在共享虚拟机上的两组 30 轮 x86 数据同样如此。以上数据都不得用来宣称性能提升或没有回退。
3. **正式验收待完成**：需要在 x86_64 和 AArch64 硬件上重新进行正式的 Gate v3 测量，且判定为 `PASS`。
