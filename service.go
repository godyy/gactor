package gactor

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/godyy/gactor/internal/utils"
	"github.com/godyy/glog"
	pkgerrors "github.com/pkg/errors"
	"golang.org/x/sync/singleflight"
)

// ServiceHandler 封装 Service 处理器需要实现的功能.
type ServiceHandler interface {
	// GetActorRegistry 获取 Actor 注册表.
	GetActorRegistry() ActorRegistry

	// GetActorRouter 获取 Actor 路由.
	GetActorRouter() ActorRouter

	// GetNetAgent 获取网络代理.
	GetNetAgent() NetAgent

	// GetPacketCodec 获取数据包编解码器.
	GetPacketCodec() PacketCodec

	// GetTimeSystem 获取时间系统.
	GetTimeSystem() TimeSystem

	// GetMonitor 获取监控器.
	GetMonitor() ServiceMonitor
}

// ServiceConfig Service 配置.
type ServiceConfig struct {
	// NodeId 服务所处节点ID.
	NodeId string

	// ActorConfig Actor 配置.
	ActorConfig

	// TimerConfig 定时器配置.
	TimerConfig

	// RPCConfig RPC 配置.
	RPCConfig

	// MaxRTT 最大网络延迟 ms, 用于控制因为网络RTT导致的超时衰减.
	// 默认值 50ms.
	MaxRTT int

	// Handler Service 处理器.
	// required.
	Handler ServiceHandler

	// QueueWriteTimeAlarmThreshold 队列写入时间报警阈值.
	// 默认值 50ms.
	QueueWriteTimeAlarmThreshold time.Duration

	// Migration 动态迁移配置.
	Migration MigrationConfig
}

func (c *ServiceConfig) init() {
	if c.NodeId == "" {
		panic("gactor: ServiceConfig: NodeId not specified")
	}

	c.ActorConfig.init()
	c.TimerConfig.init()
	c.RPCConfig.init()

	if c.MaxRTT <= 0 {
		c.MaxRTT = 50
	}

	if c.Handler == nil {
		panic("gactor: ServiceConfig: Handler not specified")
	}

	if c.Handler.GetActorRegistry() == nil {
		panic("gactor: ServiceConfig: Handler has no ActorRegistry")
	}
	if c.Handler.GetActorRouter() == nil {
		panic("gactor: ServiceConfig: Handler has no ActorRouter")
	}

	if c.Handler.GetNetAgent() == nil {
		panic("gactor: ServiceConfig: Handler has no NetAgent")
	}

	if c.Handler.GetPacketCodec() == nil {
		panic("gactor: ServiceConfig: Handler has no PacketCodec")
	}

	if c.Handler.GetTimeSystem() == nil {
		panic("gactor: ServiceConfig: Handler has no TimeSystem")
	}

	if c.QueueWriteTimeAlarmThreshold <= 0 {
		c.QueueWriteTimeAlarmThreshold = 50 * time.Millisecond
	}

	if c.Migration.MaxConcurrentActors <= 0 {
		c.Migration.MaxConcurrentActors = 256
	}
	if c.Migration.MaxConcurrentInboundActors <= 0 {
		c.Migration.MaxConcurrentInboundActors = 256
	}
	if c.Migration.MaxConcurrentForwards <= 0 {
		c.Migration.MaxConcurrentForwards = 256
	}
}

var (
	// ErrServiceBusy 服务繁忙.
	ErrServiceBusy = errors.New("gactor: service busy")

	// errServiceNotStarted 服务未启动.
	errServiceNotStarted = errors.New("gactor: service not started")

	// errServiceStarted 服务已启动.
	errServiceStarted = errors.New("gactor: service started")

	// errServiceStopping 服务正在停机.
	errServiceStopping = errors.New("gactor: service stopping")

	// errServiceStopped 服务已停机.
	errServiceStopped = errors.New("gactor: service stopped")
)

// ErrIsServiceStop error 是否表示服务停机.
func ErrIsServiceStop(err error) bool {
	return errors.Is(err, errServiceStopping) ||
		errors.Is(err, errServiceStopped) ||
		errors.Is(err, ErrCodeServiceStopped)
}

const (
	serviceStateInit     = 0 // 初始化.
	serviceStateStarted  = 1 // 服务已启动.
	serviceStateStopping = 2 // 正在停机.
	serviceStateStopped  = 3 // 已停机.
)

// serviceStateErrs Service State error 映射.
var serviceStateErrs = map[int8]error{
	serviceStateInit:     errServiceNotStarted,
	serviceStateStarted:  errServiceStarted,
	serviceStateStopping: errServiceStopping,
	serviceStateStopped:  errServiceStopped,
}

func serviceStateErr(state int8) error {
	err, ok := serviceStateErrs[state]
	if !ok {
		panic(fmt.Sprintf("gactor: invalid service state %d", state))
	}
	return err
}

// Service Actor 服务.
type Service struct {
	cfg             *ServiceConfig // 配置.
	seqIncr         uint32         // 序号自增键值.
	oriLogger       glog.Logger    // 原始日志工具.
	logger          glog.Logger    // 日志.
	*actorDefineSet                // 集成 Actor 定义.
	*timerManager                  // 定时器管理器.
	*rpcManager                    // RPC 调用管理器.
	*ackManager                    // Ack 管理器.

	mtxState sync.RWMutex    // 状态读写锁.
	state    int8            // 状态.
	stopWait *utils.StopWait // 停机等待.

	startActorGroup singleflight.Group // 合并同一 Actor 的并发启动慢路径.

	mtxMigrationAdmission sync.RWMutex // 协调迁移计划冻结与普通 Actor 创建.

	mtxActor              sync.RWMutex            // Actor 读写锁.
	priorityActors        map[int]*priorityActors // 按优先级管理的 Actor 集合.
	maxActorPriorityIndex int                     // 当前 Actor 最大优先级索引.

	mtxMigration           sync.RWMutex             // 迁移运行时读写锁.
	migration              *serviceMigrationRuntime // 迁移运行时状态；仅在启动迁移时初始化，所有字段受 mtxMigration 保护。
	migrationControlDenied uint64                   // 被拒绝的迁移控制包数量；迁移启动前也需要保留该观测值。

	mtxInboundMigration sync.Mutex               // 目标端接管运行时锁.
	inboundMigration    *inboundMigrationRuntime // 目标端接管运行时；所有字段受 mtxInboundMigration 保护。
}

func NewService(cfg *ServiceConfig, option ...ServiceOption) *Service {
	cfg.init()

	actorDefineSet := newActorDefineSet(cfg.ActorDefines)

	priorityActors := make(map[int]*priorityActors, len(actorDefineSet.priorityList))
	for _, priority := range actorDefineSet.priorityList {
		priorityActors[priority] = newPriorityActors()
	}
	for _, actorDefine := range actorDefineSet.defineMap {
		priorityActors[actorDefine.base().priority].addCategoryActors(actorDefine.base().category, newCategoryActors())
	}

	s := &Service{
		actorDefineSet:        actorDefineSet,
		cfg:                   cfg,
		state:                 serviceStateInit,
		stopWait:              utils.NewStopWait(),
		priorityActors:        priorityActors,
		maxActorPriorityIndex: -1,
	}

	s.timerManager = newTimerManager(s)
	s.rpcManager = newRPCManager(s)

	for _, o := range option {
		o(s)
	}

	s.initLogger()

	return s
}

// nodeId 返回本地节点ID.
func (s *Service) nodeId() string {
	return s.cfg.NodeId
}

// initLogger 初始化日志工具.
func (s *Service) initLogger() {
	if s.oriLogger == nil {
		s.oriLogger = createStdLogger(glog.DebugLevel)
	}
	if s.logger == nil {
		s.logger = s.oriLogger.Named("Service").WithFields(lfdNodeId(s.nodeId()))
	}
}

// setLogger 设置日志工具.
func (s *Service) setLogger(logger glog.Logger) {
	s.oriLogger = logger.Named("gactor")
	s.logger = s.oriLogger.Named("Service").WithFields(lfdNodeId(s.nodeId()))
}

// getLogger 获取 logger.
func (s *Service) getLogger() glog.Logger {
	return s.logger
}

// getStopWait 获取停机工具.
func (s *Service) getStopWait() *utils.StopWait {
	return s.stopWait
}

// getCfg 获取配置.
func (s *Service) getCfg() *ServiceConfig {
	return s.cfg
}

// genSeq 生成序号.
func (s *Service) genSeq() uint32 {
	return atomic.AddUint32(&s.seqIncr, 1)
}

// lockState 如果可以, 锁定 needState 指定的状态.
// read 表示是否读锁.
func (s *Service) lockState(needState int8, read bool) error {
	if read {
		s.mtxState.RLock()
	} else {
		s.mtxState.Lock()
	}

	state := s.state
	if state == needState {
		return nil
	}

	if read {
		s.mtxState.RUnlock()
	} else {
		s.mtxState.Unlock()
	}

	return serviceStateErr(state)
}

// unlockState 解锁状态. read 表示是否读锁.
func (s *Service) unlockState(read bool) {
	if read {
		s.mtxState.RUnlock()
	} else {
		s.mtxState.Unlock()
	}
}

// lockNotStopped 如果已启动且未完全停机, 锁定状态.
func (s *Service) lockNotStopped(read bool) error {
	if read {
		s.mtxState.RLock()
	} else {
		s.mtxState.Lock()
	}

	state := s.state
	if state != serviceStateInit && state != serviceStateStopped {
		return nil
	}

	if read {
		s.mtxState.RUnlock()
	} else {
		s.mtxState.Unlock()
	}

	return serviceStateErr(state)
}

// isRunning 返回是否运行中.
func (s *Service) isRunning() bool {
	s.mtxState.RLock()
	defer s.mtxState.RUnlock()
	return s.state == serviceStateStarted
}

// checkStarted 检查是否正在运行.
func (s *Service) checkStarted() error {
	if err := s.lockState(serviceStateStarted, true); err != nil {
		return err
	}
	s.unlockState(true)
	return nil
}

// checkNotStopped 检查是否已启动且未完全停机.
func (s *Service) checkNotStopped() error {
	if err := s.lockNotStopped(true); err != nil {
		return err
	}
	s.unlockState(true)
	return nil
}

// Start 启动.
func (s *Service) Start() error {
	if err := s.lockState(serviceStateInit, false); err != nil {
		return err
	}
	defer s.unlockState(false)

	s.state = serviceStateStarted

	// timer.
	s.startTimerManager()

	// rpc.
	s.startRpcManager()

	// ack
	s.startAckManager()

	s.logger.Info("started")

	return nil
}

// Stop 停机.
func (s *Service) Stop() error {
	if err := s.lockState(serviceStateStarted, false); err != nil {
		return err
	}
	s.state = serviceStateStopping
	s.unlockState(false)

	s.logger.Info("stopping")
	// 停机不等同于迁移收敛；立即唤醒等待者并返回明确的停机错误。
	s.abortMigrationWaiters()

	s.stopActors()

	s.mtxState.Lock()
	s.state = serviceStateStopped
	s.mtxState.Unlock()

	s.stopWait.Stop(true)

	s.logger.Info("stopped")

	return nil
}

// encodePacket 编码数据包.
func (s *Service) encodePacket(ph PacketHead, payload any) ([]byte, error) {
	var (
		buf *Buffer
		err error
	)

	if payload == nil {
		buf, err = s.allocPacketBuf(ph, 0)
	} else {
		codec := s.cfg.Handler.GetPacketCodec()
		buf, err = codec.Encode(s.allocPacketBuf, ph, payload)
	}
	if err != nil {
		return nil, err
	}

	data := buf.SetBuf(nil)
	s.freeBuffer(buf)
	return data, nil
}

// allocPacketBuf 分配数据包缓冲区.
func (s *Service) allocPacketBuf(ph PacketHead, payloadLen int) (*Buffer, error) {
	// 分配字节切片.
	l := sizeOfPacketType + ph.getLen() + payloadLen
	buf := s.allocBuffer(l)

	// 编码包头.
	if err := buf.WritePacketType(ph.PacketType()); err != nil {
		s.freeBuffer(buf)
		return nil, err
	}
	if err := ph.encode(buf); err != nil {
		s.freeBuffer(buf)
		return nil, err
	}
	return buf, nil
}

// encodePayload 编码负载数据.
func (s *Service) encodePayload(pt PacketType, payload any) (*Buffer, error) {
	data, err := s.cfg.Handler.GetPacketCodec().EncodePayload(pt, payload)
	if err != nil {
		return nil, err
	}
	return NewBuffer(data), nil
}

// decodePayload 解码负载数据.
func (s *Service) decodePayload(pt PacketType, b *Buffer, v any) error {
	return s.cfg.Handler.GetPacketCodec().DecodePayload(pt, b, v)
}

// getBytes 获取容量为 cap 的字节切片.
func (s *Service) getBytes(cap int) []byte {
	return s.cfg.Handler.GetPacketCodec().GetBytes(cap)
}

// putBytes 回收字节切片
func (s *Service) putBytes(b []byte) {
	s.cfg.Handler.GetPacketCodec().PutBytes(b)
}

// allocBuffer 分配缓冲区.
func (s *Service) allocBuffer(len int) *Buffer {
	return NewBuffer(s.getBytes(len))
}

// freeBuffer 回收缓冲区.
func (s *Service) freeBuffer(buf *Buffer) {
	if buf == nil {
		return
	}

	bytes := buf.SetBuf(nil)
	if bytes != nil {
		s.putBytes(bytes)
	}
	buf.Release()
}

// send 发送字节数据.
func (s *Service) send(nodeId string, b []byte) error {
	return s.cfg.Handler.GetNetAgent().Send2Node(nodeId, b)
}

// sendLocalPacket 发送本地数据包.
func (s *Service) sendLocalPacket(ph PacketHead, payload any) error {
	// 编码数据包.
	b, err := s.encodePacket(ph, payload)
	if err != nil {
		s.logger.ErrorFields("[sendLocalPacket] encode packet failed", lfdPacketType(ph.PacketType()), lfdError(err))
		return ErrCodeEncodePacketFailed
	}

	return s.onLocalPacket(b)
}

// sendRemotePacket 发送远程数据包.
func (s *Service) sendRemotePacket(nodeId string, ph PacketHead, payload any) error {
	// 编码数据包.
	b, err := s.encodePacket(ph, payload)
	if err != nil {
		s.logger.ErrorFields("[sendRemotePacket] encode packet failed", lfdPacketType(ph.PacketType()), lfdError(err))
		return ErrCodeEncodePacketFailed
	}

	// 添加待确认数据包.
	s.addPacket2Ack(nodeId, ph.PacketType(), ph.getSeq(), b)

	// 发送数据.
	if err = s.send(nodeId, b); err != nil {
		// 若发送失败, 直接移除待确认数据包.
		s.remPacket2Ack(ph.PacketType(), ph.getSeq())
		return pkgerrors.WithMessage(err, "send packet")
	}

	return nil
}

// encodeRawPacket 将原始 payload 直接拼装为数据包.
func (s *Service) encodeRawPacket(ph PacketHead, payload []byte) ([]byte, error) {
	buf, err := s.allocPacketBuf(ph, len(payload))
	if err != nil {
		return nil, err
	}
	defer s.freeBuffer(buf)

	// allocPacketBuf 已完成包类型和包头编码，此处仅追加原始 payload。
	if len(payload) > 0 {
		if _, err := buf.Write(payload); err != nil {
			return nil, pkgerrors.WithMessage(err, "write raw payload")
		}
	}

	return buf.SetBuf(nil), nil
}

// sendRemoteRawPacket 发送携带原始 payload 的远程数据包.
func (s *Service) sendRemoteRawPacket(nodeId string, ph PacketHead, payload []byte) error {
	// 直接拼包，避免对 payload 做二次业务编码.
	b, err := s.encodeRawPacket(ph, payload)
	if err != nil {
		s.logger.ErrorFields("[sendRemoteRawPacket] encode packet failed", lfdPacketType(ph.PacketType()), lfdError(err))
		return ErrCodeEncodePacketFailed
	}

	s.addPacket2Ack(nodeId, ph.PacketType(), ph.getSeq(), b)
	if err = s.send(nodeId, b); err != nil {
		s.remPacket2Ack(ph.PacketType(), ph.getSeq())
		return pkgerrors.WithMessage(err, "send packet")
	}

	return nil
}

// sendPacket 编码数据包, 并发送数据包到 nodeId 指定的节点.
func (s *Service) sendPacket(nodeId string, ph PacketHead, payload any) error {
	if nodeId == s.nodeId() {
		return s.sendLocalPacket(ph, payload)
	} else {
		return s.sendRemotePacket(nodeId, ph, payload)
	}
}

// getTimeSystem 获取时间系统.
func (s *Service) getTimeSystem() TimeSystem {
	return s.cfg.Handler.GetTimeSystem()
}
