// Copyright (c) 2026 Innnsane. All rights reserved.
// Author: Innnsane
// Co-Author: OpenAI Codex

// Package etcd 保存 Node 注册、Controller 归属、shard 分配及实际 owner。
// 不负责计算分配、停止 Actor、订阅 Kafka 或校验外部存储的 fencing。
package etcd

import (
	"context"
	"errors"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

var (
	ErrInvalid  = errors.New("etcd: invalid argument")
	ErrConflict = errors.New("etcd: ownership or assignment conflict")
)

type Node struct {
	ID      string           `json:"id"`
	Address string           `json:"address,omitempty"`
	LeaseID clientv3.LeaseID `json:"-"`
}

// Ownership 必须原样保留，释放/写入时校验它，防止旧实例操作新实例的数据。
// Epoch 是 owner key 的 CreateRevision；重新认领后增大，而非本地计数器。
type Ownership struct {
	NodeID  string
	LeaseID clientv3.LeaseID
	Epoch   int64
}

type Assignment struct {
	ShardID int32
	NodeID  string // 空字符串表示撤销分配；不会直接删除当前 owner。
}

// State 是一次线性一致读得到的完整快照。分配目标不等于实际 owner。
type State struct {
	Revision    int64
	Nodes       map[string]Node
	Assignments map[int32]string
	Owners      map[int32]Ownership
	Controller  *Ownership
}

// IEtcd 只提供控制面的最小操作，不在内部启动控制循环或重试 CAS 冲突。
// 所有远程操作由调用方传入 ctx/deadline；SDK 自己负责连接、续租和 Watch。
//
// 同一 Node 的注册、认领和释放由控制 goroutine 串行调用；Watch 可放入 select。
// 收到 Session.Done() 必须停止旧 session 的工作，不能等到 Watch 删除事件才停止。
// RPC 超时不表示写入一定失败：用 State 核对，再决定重试。
type IEtcd interface {
	// NewSession ctx 覆盖整个 session 生命周期，不要传仅用于创建请求的短期 ctx。
	// 使用 SDK Session.Lease/Done/Close；本层不再包装 session。
	NewSession(ctx context.Context, ttl int) (*concurrency.Session, error)
	// RegisterNode 注册仅允许新 ID；重复注册返回 ErrConflict，不覆盖其他进程。
	RegisterNode(ctx context.Context, lease clientv3.LeaseID, node Node) error
	// UnregisterNode 撤销整个 Node lease，同时删除该 lease 上的注册、Controller 和 shard owner。
	// 调用前必须停止该 Node 的业务；也可以直接用 Session.Close()。
	UnregisterNode(ctx context.Context, lease clientv3.LeaseID) error

	// AcquireController 非阻塞抢占：已有 Controller 则返回 ErrConflict。重试时机由调用方决定。
	AcquireController(ctx context.Context, nodeID string, lease clientv3.LeaseID) (Ownership, error)
	ReleaseController(ctx context.Context, owner Ownership) error
	// SetAssignments 一个事务提交整批分配，并校验 Controller 身份和目标 Node 存在。
	// 受 etcd 事务操作数限制；大规模 rebalance 由调用方分批，不暗中拆成非原子写入。
	SetAssignments(ctx context.Context, controller Ownership, assignments ...Assignment) error

	// ClaimShard 只有被分配的、仍注册在该 lease 上的 Node 才能认领；不能覆盖已有 owner。
	ClaimShard(ctx context.Context, shardID int32, nodeID string, lease clientv3.LeaseID) (Ownership, error)
	// ReleaseShard 旧 Node 完成停止/存档/安全 offset 提交后释放；旧 epoch 不能删除新 owner。
	ReleaseShard(ctx context.Context, shardID int32, owner Ownership) error

	State(ctx context.Context) (State, error)
	// Watch revision 是起始版本（包含）；先 State，再 Watch(state.Revision+1)，避免漏事件。
	// 返回 SDK 原生批量事件，保留 Err()/CompactRevision/PrevKv 等信息。
	// channel 关闭或出错时不能继续认为视图有效；压缩后重新 State，再建立 Watch。
	Watch(ctx context.Context, revision int64) clientv3.WatchChan
}
