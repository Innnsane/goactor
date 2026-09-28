# etcd 最小实现

本包只保存控制面数据并提供原子操作，不接入 `core.Node`，不计算哈希分配，
不自动迁移 Actor，也不自动调用 MQ。所有 shard ID 为 `int32`。

## 数据

假设 prefix 为 `/goactor/demo`：

| Key | Value | Lease |
| --- | --- | --- |
| `nodes/{nodeID}` | Node JSON（ID、Address） | Node session |
| `controller` | Node ID | Controller 所在 Node session |
| `assignments/{shardID}` | 目标 Node ID | 无，保留分配计划 |
| `owners/{shardID}` | 实际 Node ID | owner 所在 Node session |

一个进程一个 session，多个 shard 共用该进程的 lease；并不是一个 shard 一个续租协程。
同一 prefix 由本包独占。Node ID 不允许 `/`，避免 key 层级歧义。

`Ownership.Epoch` 取 owner key 的 `CreateRevision`，重新认领后获得更大的 epoch。
这个顺序以同一 etcd 集群的正常 revision 历史为前提；灾备恢复、重建集群不能直接当作普通重启。
etcd CAS 只保护这里的 key；Kafka、存档和外部副作用仍需自己的失效检查/幂等/fencing。

## 接口

| 方法 | 用途 |
| --- | --- |
| `NewSession(ctx, ttl)` | 创建并由 SDK 续租，返回原生 `*concurrency.Session` |
| `RegisterNode(ctx, lease, node)` | 注册新 Node；重复 ID 返回 `ErrConflict` |
| `UnregisterNode(ctx, lease)` | 撤销整个进程的 lease，连同该 lease 的 owner/controller 一起删除 |
| `AcquireController(ctx, nodeID, lease)` | 一次事务尝试成为 Controller；已有 Controller 则返回 `ErrConflict` |
| `ReleaseController(ctx, owner)` | 按 node、lease、epoch 比较释放，不能删除后继 Controller |
| `SetAssignments(ctx, controller, assignments...)` | 校验 Controller 身份后原子更新一批分配；NodeID 为空表示撤销 |
| `ClaimShard(ctx, shardID, nodeID, lease)` | 检查目标分配、Node 注册 lease 和 owner 不存在，再创建 owner |
| `ReleaseShard(ctx, shardID, owner)` | 按 node、lease、epoch 比较释放 |
| `State(ctx)` | 一次线性一致读返回全部控制面状态及 revision |
| `Watch(ctx, revision)` | 从指定 revision（包含）开始，返回原生 SDK Watch channel |

`AcquireController` 是最小的单 key 抢占，不是排队选主。失败者根据 Watch 中的删除事件重试；
多个竞争者同时重试时，只有一个事务成功。本包不启动竞选循环。

`SetAssignments` 不覆盖实际 owner，也不强制回收仍存活的旧 Node。
一个事务受服务端操作数/请求大小限制；1024 个 shard 的分配由 Controller 分批调用。
同一批不能重复写一个 shard；任一比较失败整批不生效。

## 使用方式

SDK 配置和连接生命周期直接由调用方管理，不重复包装：

```go
client, err := clientv3.New(clientv3.Config{
    Endpoints:   []string{"127.0.0.1:2379"},
    DialTimeout: 5 * time.Second,
})
if err != nil {
    return err
}
defer client.Close()

registry, err := etcd.New(client, "/goactor/demo")
if err != nil {
    return err
}
session, err := registry.NewSession(ctx, 10) // ctx 是 Node 生命周期，不是短期 RPC deadline。
if err != nil {
    return err
}
defer session.Close()
if err := registry.RegisterNode(ctx, session.Lease(), etcd.Node{ID: nodeID}); err != nil {
    return err
}

state, err := registry.State(ctx)
if err != nil {
    return err
}
// 先处理初始 state；再监听下一版本，期间发生的变化仍能收到。
events := registry.Watch(ctx, state.Revision+1)
for {
    select {
    case <-session.Done():
        return errors.New("node lease lost") // 上层必须立即停止旧 session 的业务。
    case <-ctx.Done():
        return ctx.Err()
    case response, ok := <-events:
        if !ok {
            return errors.New("etcd watch closed")
        }
        if err := response.Err(); err != nil {
            return err // 上层重新 State + Watch；压缩错误不能忽略。
        }
        for _, event := range response.Events {
            // 将 event 投递给控制循环，或当前就在控制循环中处理。
            // event.Type 区分 Put/Delete；PrevKv 保存删除/修改前的数据。
            _ = event
        }
    }
}
```

这是控制面用法片段，不是自动运行的 Node。所有普通 RPC 应由调用方设置 deadline。
`New` 不连接/探活；首次 RPC 会报告连接错误。

Watch 每次可能返回多条事件。按顺序处理完整批次，再推进本地 revision。
需要重建 Watch 时取消旧 Watch 的 ctx；压缩后重新读取 State，不从过期 revision 无限重试。
Watch 不携带业务停止保障，也不要仅以“没有删除事件”判断自己仍拥有 shard。
传入 `revision <= 0` 使用 SDK 的“从当前变化开始”语义，不能替代 State 后的 `revision+1`。

## 正常迁移与故障

1. Controller 将 shard 的 assignment 从 A 改为 B。
2. A 收到变化，停止相应 shard 的新工作，完成 Actor 停止、存档及安全 offset 提交，再 ReleaseShard。
3. B 在 owner 释放后 ClaimShard 成功，才允许恢复该 partition 的消费。
4. A 故障时，lease 过期会删除 owner；B 仍需先具备有效 assignment 才能认领。

撤销 assignment 同样要求当前 owner 主动停止并释放。
Node 注册不允许覆盖同名存活进程；重启使用新 session，等旧 lease 失效后重新注册。
Session.Done() 表示不再有持续持有 lease 的证明，旧 Node 必须停止；
SDK 断连到确认失效期间，以及正在执行的远程调用，不能靠这个包自动消除双写风险。

RPC 超时/取消可能发生在服务端已经提交之后。不能把错误等同于“没有生效”，
应通过 State 核对 owner、lease、epoch 或 assignment；冲突也不做无条件重试。
正常退出先停止业务，再 Session.Close/UnregisterNode；如果先取消 session ctx，
Session.Close 可能无法立即 revoke，剩余 key 将等 TTL 过期。

## 验证

离线单测覆盖参数校验、取消、状态解码和 owner 比较条件。真实事务/Watch/lease 场景有可选集成测试：

```sh
go test ./etcd
ETCD_TEST_ENDPOINT=127.0.0.1:2379 go test ./etcd -run TestIntegration -v
```

仅使用隔离测试 etcd。集成测试创建随机前缀和独立 lease，不删除其他命名空间；
没有设置环境变量时跳过，不代表已经验证真实 etcd。
