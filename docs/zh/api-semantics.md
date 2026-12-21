# API 语义

一切都在命名空间 `shm_pubsub` 中。`Topic<Config>` 映射一块命名共享内存；`Publisher` 和 `Subscriber` 是它上面的端点，各自占用一个槽，直到析构。

## 配置

`Config` 提供 `kBlockCount`、`kBlockSize`（含 64 字节块头）、`kQueueCapacity`、`kMaxPublishers`、`kMaxSubscribers`、`kMaxGroups`、每端点的贷款上限、`kTimestamps`，以及可选的第二块池 `kLargeBlockCount` / `kLargeBlockSize`（默认 0）。`loan()` 选择能装下的最小尺寸类。大于等于 `kBlockCount` 的 id 属于大块。`WriteLoan::capacity()` 返回这块的载荷上限。编译期的“不会耗尽”预算只覆盖小块；大块用完会返回 `kPoolExhausted`，除非 `kLargeBlockCount` 自己也满足同一预算。

从 `DefaultConfig` 派生并改写要改的常量。区域头里存着配置哈希和布局版本（11）。配置或布局不同的进程附加时抛 `std::runtime_error`。

## 发布

| 调用 | 结果 |
|---|---|
| `loan(size, write)` | 借出一块。`kLoanLimit`、`kMessageTooLarge`、`kInvalidArgument`、`kPoolExhausted`（修复之后仍然没有空闲块）。 |
| `publish(std::move(write))` | 只要贷款属于本发布者就消费它。对 `kBlock` 组最多等 `Options::block_timeout`。 |
| `publish(std::move(write), timeout)` | 同上，超时由参数给出。某个 `kBlock` 组一直满则 `kTimedOut`。 |
| `publish(writes, n)` | 一批贷款，一次钉住、每个队列最多唤醒一次。 |
| `publish_copy` | 没有订阅者时不分配，返回 `kNoSubscribers`。 |

`PublishResult::ok()` 对 `kOk`、`kNoSubscribers`、`kPartial` 为真。

## 订阅

`SubscriberOptions`：`group`（0 为私有队列）、`overflow`（`kDropNewest`、`kDropOldest`，组还可以 `kBlock`）、`durable`（最后一个成员离开后保留积压）、`delivery`（`kAtMostOnce` 或 `kAtLeastOnce`）、`max_deliveries`（0 为不限制，最大 254）。

组策略由第一个成员写定，后来的成员选项不一致则抛 `std::invalid_argument`。私有队列不能使用 `kBlock`、`durable`、投递策略或 `max_deliveries`。

`ReadLoan::delivery_count()` 首次为 1，再次投递后变大。`requeue()` 把组消息放回队列：`kQueueFull` 保留贷款，`kDeadLettered` 消费贷款并计入 `dead_lettered`。

非 durable 的组在最后一个成员离开，或回收者确认每个成员都已死亡时，先结束这一化身再释放死槽：纪元前进，积压和尚未重投的持有都计入 `discarded`。同一时刻加入的成员保留自己新置的位。durable 组保留积压；队列已满时把持有停放到区域表，下一个成员仍能加入并取走。成员关系是位图，`GroupInfo::members` 就是置位个数。

**组的化身。** 从有成员加入空组到最后一个成员离开，是组的一个化身，编号为 `GroupInfo::epoch`，一个 64 位计数器，最后一个成员每次离开时加一。成员关系字里同时带着这个计数器的低位（位图之上、closing 标志之下），最后一个离开者才能在清掉成员位的同一次原子操作里发布新的标记。计数器在组重新开放之前补齐。只剩 8 位标记的配置（55 个订阅者槽）因此不会把 256 次离开再加入当成原来的化身。默认 16 个订阅者槽留下 47 位标记；无论哪种配置，发布者比较的都是这个计数器。发布者先记下它看到的化身，在组队列里预留一个格子，然后再检查一次；若这期间化身已结束或被替换，就撤回消息：格子变成会被跳过的墓碑，该组不计为目标，结果报告未投递。

- **非 durable。** 成员只收到自己这个化身接受的消息。最后一个成员离开时，此前排队的一切都被丢弃（计入 `GroupInfo::discarded`），包括发布者已通过检查但尚未写入格子的消息；后来化身的成员遇到它们时直接跳过。
- **durable。** 任何化身接受的消息都留在积压里，跨任意多个化身，直到有成员取走；检查时发现组为空或已换代的消息被撤回。`delivered` 是精确的：消息在积压里当且仅当发布计入了该组。最后一个成员离开前刚被接受的发布可能在 `unsubscribe()` 返回后才落入队列，它同样属于积压。
- **两者。** 被撤回的发布从不淘汰任何消息。`kDropOldest` 发布者发现组队列已满时，先标记最旧的格子（成员无法取走），再确认化身：化身已结束则恢复格子并撤回消息；否则淘汰在确认时生效，那时化身仍然开放。若空出的格子先被其他发布者占用，发布者会重试：化身仍然开放时它会再次淘汰，因此一次发布可能淘汰多于一条消息（最多两条），队列保留最新的条目。持久组中，发布一旦淘汰过，其消息即属于积压，即使最后一个成员在写入前离开：若重试时化身已结束，它按最新消息丢弃（`kQueueFull`，计入 `dropped_newest`），而不会撤回；非持久组则撤回。发布者决定期间成员在被标记的格子后等待，就像在预留的格子后等待一样；已死亡发布者的标记由 `collect_garbage()` 或 `recover()` 撤销。成员正处于某个操作中（例如取到被标记的队首）时，`recover()` 和 `collect_garbage()` 的完整修复回退可能返回 `kBusy`，应重试。死掉的至少一次成员仍持有消息、组里还有活成员、而组队列没有空位时同样返回 `kBusy`：持有位保留，不释放该块，也不计入 `dropped_newest`；读者排空一个格子后再调用，消息会回到队列。持久组在没有空位时把持有记到区域的待重投表并释放死槽，替代者可以加入，格子空出后再入队。同一块被两个组持有时是两行、两份队列引用。每一行是包含代号的一个字，这份队列引用只由把该字 CAS 回空的那一个完成者释放一次；另一个消费者接着完成同一次冲刷时（包括原冲刷者被暂停但仍活着），不会再释放一次。过期的清理对不上已被复用的行，因此仍被队列引用的块不会进入空闲表。锁不到可记账的槽时，冲刷把这一行留给下一次 `take` 或之后的回收。正常路径只用相对的 `fetch_add` 或 `fetch_sub` 改引用，不做在线绝对重算，也没有按块的引用世代。完整恢复是唯一的绝对重写：它拿维护锁，关掉 `admit`，重查每个活动字，再用采样到的持有位和队列引用对一个块字做一次 CAS。`activate()` 不改变活动计数，只清掉槽上留下的非空闲操作。复用的空闲槽没有推测引用，新主人开始操作时计数才增加。块字没有世代。64 字节块头的最后 8 字节留作保留字段，布局 12 的区域大小不变。`kProtocolId` 混进 `config_hash()`，上一版引用纪元协议写出的区域会被拒绝。之后的回收若仍看到同一借用的已发布或已武装行，就完成这一行，而不是另投一份并留下没有主人的行。记账前的重试补上那一份队列引用；记账之后引用已经在，不再补第二次。非持久组在回收者确认没有活成员时先关闭这一化身，持有计入 `discarded`。`collect_garbage()` 因可能泄漏而转入 `recover()` 时也是如此。等待空间的 `kBlock` 发布者在化身结束时被唤醒，立即返回并撤回消息（无其他目标接收时为 `kNoSubscribers`），而不是 `kTimedOut`。撤回会唤醒等在被撤回格子后面的读者。
- **容量。** 已看到化身结束的发布者不预留格子就撤回。落在发布者预检通过之后、预留后复核之前的关闭会留下墓碑，它占用队列的一个格子直到到达队首：环形队列按顺序释放格子，中间的墓碑无法提前回收。例如容量为 4 时，旧发布者在最后一个成员离开前通过预检，在下一化身写入 A、B、C 之后才预留，其墓碑位于 C 之后，第四条消息 D 会淘汰 A。淘汰墓碑不丢弃任何消息，也不计入 `dropped_oldest`。

`snapshot()` 和 `inspect()` 返回的 `Snapshot` 里，`slots[i]` 对应槽 `i`（即 `slot()` 的返回值）；`groups` 只含组 `1..kMaxGroups`，所以 `groups[i]` 是组 `i + 1`，按 id 查找用 `snap.group(id)`，越界返回 `nullptr`。

`take` 在队列空时不写活动字。`wait_take` 在 futex 上等待。`Options::self_heal`（默认开）让端点在队列卡住、队列满或池空时自己调用 `collect_garbage()`，每个进程每个 `self_heal_interval`（默认 10 ms）最多一次，而且只在没有别的线程正在回收时进行。池空的 `loan()` 另有一份同样间隔的额度，不会被队列触发的修复用掉；它会等本进程里正在进行的修复结束，并在 `recover()` 返回 `kBusy` 时最多重试三次，之后仍无空闲块才返回 `kPoolExhausted`。

## 顺序

每个队列是 FIFO。同一发布者在同一队列上保持发布顺序。私有订阅者至多一次。组默认至多一次；`kAtLeastOnce` 会把成员死亡时拿着或已经声明但未转换的消息放回组队列，崩溃发生在这一步中间时可能投递两次。
