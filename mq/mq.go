// Copyright (c) 2026 Innnsane. All rights reserved.
// Author: Innnsane
// Co-Author: OpenAI Codex

// Package mq 定义两种按 Actor shard 路由的消息接口：[IMQ] 使用 Kafka 分区位点，
// [AckMQ] 独立确认每次投递（适用于 JetStream、RabbitMQ）。
//
// shard 的归属由外部 Controller/lease 决定，而不是由 MQ 消费者分配决定。
package mq

import (
	"context"
	"errors"
	"fmt"
	"time"

	"goactor/message/mm"
)

const (
	// OffsetBeginning 从分区当前仍保留的最早消息开始消费。
	OffsetBeginning int64 = -2
	// OffsetEnd 从当前分区末尾开始，只消费之后新到达的消息。
	OffsetEnd int64 = -1
)

var ErrInvalid = errors.New("mq: invalid argument")

type TopicPartition struct {
	Topic     string
	Partition int32
}

// ShardOffset 表示配置 Topic 下的 shard 及要提交的下一条 offset。
type ShardOffset struct {
	ShardId int32
	Offset  int64
}

type Header = mm.Header

// PublishResult 是 broker 确认后的消息位置。
type PublishResult struct {
	TopicPartition
	Offset    int64
	Timestamp time.Time
}

// Message 是本包对 Kafka record 的抽象，与 core 使用什么业务序列化格式无关。
// Value 仍然是原始字节，由上层 Actor 决定如何反序列化。
type Message struct {
	TopicPartition
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// DecodeError 保存无法解码的原始 record（独立拥有字节缓冲区）。
// 调用方必须处理该位置或 Seek 重试，不能越过它提交 checkpoint。
type DecodeError struct {
	Message Message
	Err     error
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("decode %s/%d/%d: %v", e.Message.Topic, e.Message.Partition, e.Message.Offset, e.Err)
}

func (e *DecodeError) Unwrap() error { return e.Err }

// IMQ 按 shard 收发 Actor 消息。消费进度由每条投递的 ACK 决定，
// 不需要 Seek 或提交连续 offset。它不保证消息有序，也不授予 shard 所有权。
type IMQ interface {
	// Publish 按 mm.ActorShardID(msg.Receiver.Id) 路由。只有目标持久化队列或流
	// 已确认接收才返回 nil；这不表示目标 Actor 已处理。超时或断线时结果可能未知，
	// 重试必须沿用原来的非空 MessageId。允许多个 goroutine 并发发布。
	Publish(ctx context.Context, msg mm.Message) error

	// OpenShard 打开一个 shard 的消费会话。Node 应先取得 shard 所有权；
	// 迁移后新 owner 接续同一持久化队列或 durable consumer，而非从头订阅。
	// ctx 仅限制打开操作；会话由调用方 Close。
	OpenShard(ctx context.Context, shardID int32) (IConsumer, error)

	// Close 释放客户端资源。Node 应先停止发布，并关闭自己打开的消费会话。
	Close() error
}

// IConsumer 是一个 shard 的手动 ACK 会话。适配器必须限制未确认投递数
// （JetStream MaxAckPending / RabbitMQ prefetch），不能在本地无限预读。
// 读取协程可以等待 Receive，同时由 Node 协程处置先前收到的 IDelivery。
type IConsumer interface {
	// Receive 等待下一次投递，由该 shard 的一个读取协程调用。成功时返回非 nil
	// 的 IDelivery；即使消息内容损坏，也要返回句柄，由 IDelivery.Message 报解码错误。
	// ctx 取消只结束本次等待，不确认消息。mailbox 满时可暂停调用 Receive，
	// 不应因此 Nack 消息，也不要在 Node 处理快照的事件循环里阻塞等待。
	Receive(ctx context.Context) (IDelivery, error)

	// Close 停止本地消费，唤醒阻塞的 Receive 使其返回错误。不删除队列或
	// durable consumer，不确认遗留消息。关闭后旧 IDelivery 不可再用。
	Close() error
}

// IDelivery 代表一次投递，而不是一条业务消息。重投会产生新句柄，但保留原 MessageId。
// 句柄由 Node 保管，不写入快照；也不能用 MessageId 或 mm.Message.Offset 代替。
// 会话关闭或被替换后，适配器必须拒绝用旧句柄确认新会话的投递。每个句柄由
// 一个调用方处置一次：Ack、Nack 或 DeadLetter，不并发调用或在结果不明时补发 Nack。
type IDelivery interface {
	// Message 解码 Actor 消息，供 Node 投递到 mailbox。解码失败时不要交给 Actor；
	// 句柄仍持有原始消息，可用 DeadLetter 保留故障现场。
	Message() (mm.Message, error)

	// Ack 只确认本次投递。Node 在捕获快照时固定它覆盖的投递列表，等对应
	// State 和 Dedup 一起持久化成功后，才逐条 Ack。例如同一 shard 的 10、12
	// 已存盘而 11 尚未存盘，可以确认 10、12，不能累计确认到 12。
	// 已落盘的重复消息可直接 Ack；仅命中内存 dedup 的重复投递也要等存盘。
	// 对应 JetStream 的显式 Ack() / RabbitMQ 的 Ack(false)，不要求逐条等待
	// broker 回执。结果不明时不回滚 Actor 状态；重投后通过持久化去重处理。
	Ack() error

	// Nack 请求重新投递这一条，不表示丢弃，也不保证延时或排到队尾。
	// 对应 JetStream Nak() / RabbitMQ Nack(false, true)。
	Nack() error

	// DeadLetter 将原始消息及 reason 转存到配置的死信目的地。先确认死信发布
	// 成功，再确认原投递；未配置目的地或发布未获确认时不得 ACK 原投递。
	// 两步不是原子操作，断线可能产生重复死信。调用方不要再单独 Ack。
	DeadLetter(ctx context.Context, reason string) error
}
