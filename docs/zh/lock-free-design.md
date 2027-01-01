# 无锁设计

数据路径不拿互斥锁。发布、贷款、取走和释放都由原子操作和每个槽上的活动字组成。`collect_garbage()` 和 `recover()` 在调用进程里拿一把进程内的互斥锁，避免两个线程同时修同一块区域；队列卡住或队列满触发的 self-heal 用 `try_lock`，拿不到就跳过；`loan()` 发现池空时会等正在进行的修复结束再重试。

队列是有界 MPMC：预留用 CAS 推进 `enqueue_pos`，提交把单元的序号从“位置”改成“位置+1”。取走同样用 CAS 声明队头。墓碑是读者会跳过的已提交单元。

发布者在投递期间把目标订阅者的位写进自己的 `pinned` 掩码，然后做一次顺序栅栏并再确认目标仍是活跃的。回收者把槽改成 `RECLAIMING` 之后做栅栏，并等到没有活发布者的掩码还指着这个槽。因此回收不会和正在入队的发布者交叉。

组的 `kBlock` 在操作之外等待空位，发布者此时不钉住任何槽，所以它睡着不会挡住回收。

块的引用字把“谁持有”和“有多少队列引用”放在同一个原子里，转换和释放都是一次 RMW，崩溃只可能留下多算的引用，不会留下算不清的中间态。多算的引用由重算或 `recover()` 收回。

## 唤醒与内存序正确性

每个队列拥有独立缓存行上的 `WakeWord {generation, waiters}`，每个消费组另有一个 `group.space` 供 `Overflow::kBlock` 发布者等待空位。三类唤醒路径均基于 Dekker StoreLoad 模式：等待方先 `waiters.fetch_add(1, seq_cst)` + `seq_cst` 栅栏 + 复查条件再休眠；唤醒方先发布状态变更 + `seq_cst` 栅栏 + `relaxed` 读取 `waiters`，非零时递增 `generation`（`release`）并调用 `futex_wake`。

1. **读者等待方（`wait_take()` 与 `WaitSet`）**：
   - 等待方递增 `waiters`、执行 `seq_cst` 栅栏、`acquire` 读取 `generation`、复查 `running_` 与 `take()`，确认队列仍为空后才进入 `FUTEX_WAIT`（或 `WaitSet` 的 `futex_waitv`）。
   - 正常发布者在提交队列单元后执行 `seq_cst` 栅栏，再 `relaxed` 读取 `q.wake.waiters`；非零时递增 `generation` 并唤醒。
   - 两条 `seq_cst` 栅栏存在全局全序：要么发布者的提交在读者复查前可见（读者不休眠），要么读者的 `waiters` 递增在发布者读取前可见（发布者必唤醒），不会丢失唤醒。

2. **`Overflow::kBlock` 发布者等待方（`deliver_blocking()` 与独立 `wake_space()`）**：
   - 发布者在 `deliver_blocking()` 中递增 `group.space.waiters`、执行 `seq_cst` 栅栏、读取 `generation`、重新尝试 `deliver()` 并检查 `same_incarnation(group, seen)`，仅在仍满且该代未关闭时休眠。
   - `take()` 释放组队列单元或组关闭结束该代时单独调用 `wake_space()`，`wake_space()` 保留自身的 `seq_cst` 栅栏后再调用 `wake_space_relaxed()`。
   - 由同样的 `seq_cst` 全序保证：要么空位释放 / 组关闭在发布者复查前可见，要么 `wake_space()` 看到 `waiters != 0` 并唤醒发布者。

3. **异常恢复补偿唤醒（`wake_after_recovery()`）**：
   - `recover()` 与 `collect_garbage()` 的所有返回路径都会调用 `wake_after_recovery()`，依次检查所有消费组的读者队列、所有消费组的 `space` 字，以及所有非空闲私有订阅者的读者队列（最多 `2 * kMaxGroups + kMaxSubscribers` 个 wake word）。
   - `wake_after_recovery()` 在全部恢复/回收状态变更完成后、第一次读取 `waiters` 前执行**一次** `seq_cst` 栅栏，随后批量调用 `wake_readers_relaxed()` 与 `wake_space_relaxed()`。
   - **单栅栏充分性**：在 C++11 内存模型中，入口处的单次 `seq_cst` 栅栏 `F_waker` 按程序序排在所有先前的状态修改之后、所有后续 `waiters.load(relaxed)` 之前。对任意等待方 `W_i` 的 `seq_cst` 栅栏 `F_waiter`，全局全序必然满足 `F_waker < F_waiter`（恢复结果对 `W_i` 复查可见）或 `F_waiter < F_waker`（`W_i` 的 `waiters` 递增对 `wake_after_recovery()` 的对应读取可见）。为每个 wake word 重复加栅栏不会提供额外保证。
   - **不可弱化**：`acquire`/`release` 不能提供无关原子变量之间的 StoreLoad 排序，弱化会导致双方互相错过而丢失唤醒。等待方注册、条件复查、`generation`、futex 与生命周期协议均保持不变。
