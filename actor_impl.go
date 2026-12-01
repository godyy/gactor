package gactor

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/godyy/glog"
	"github.com/godyy/gmpsc"
	"github.com/godyy/gutils/container/kv"
)

// actorImpl Actor 内部实现接口封装.
type actorImpl interface {
	Actor
	core() *actorCore
	start() error
	stop(shutdown bool) error
	stopped()

	// receiveAsyncCall 接收异步调用参数.
	receiveAsyncCall(id uint32, value any, err error) error

	// invokeAsyncCall 调用异步调用.
	invokeAsyncCall(id uint32, value any, err error)

	// onAsyncCallTimeout 异步调用超时.
	onAsyncCallTimeout(ActorTimerArgs)
}

// actorStart Actor 启动逻辑.
func actorStart(a actorImpl) error {
	core := a.core()

	if err := core.start(); err != nil {
		return err
	}

	// 启动主循环.
	go actorLoop(a)

	return nil
}

// actorBeforeLoop 主循环前置逻辑.
func actorBeforeLoop(a actorImpl) error {
	core := a.core()
	svc := core.service()

	// 启动存续定时器.
	if core.needRecycle() {
		core.keepAliveTimerId = a.StartTimer(svc.getCfg().KeepAliveInterval, true, actorOnKeepAlive, nil)
	}

	// 启动行为.
	if err := a.Behavior().OnStart(); err != nil {
		core.getLogger().ErrorFields("OnStart failed", lfdError(err))
		a.core().service().monitorActorOnStartErr(a.core().category)
		return ErrCodeActorStartFailed
	}

	core.getLogger().DebugFields("OnStart")

	// 重置回收定时器.
	core.resetRecycleTimer(false)

	return nil
}

// actorLoop Actor 主循环逻辑.
func actorLoop(a actorImpl) {
	defer recoverAndLog("actor loop panic", a.core().getLogger(), func() {
		a.core().service().monitorActorPanic(a.core().category)
		actorStopWithErr(a, ErrCodeActorLoopError)
	})

	// 主循环前置逻辑.
	if err := actorBeforeLoop(a); err != nil {
		actorStopWithErr(a, err)
		return
	}

	core := a.core()
actor_loop_for:
	for {
		// 处理优先信箱.
	handle_pri:
		for {
			select {
			case msg := <-core.priMessageBox:
				actorHandleMsg(a, msg)
			case <-core.sigStop:
				break actor_loop_for
			default:
				break handle_pri
			}
		}

		// drain/等待迁移结果阶段只处理优先消息，不消费普通信箱。
		if core.hasFlag(actorFlagMigrationDraining) || core.hasFlag(actorFlagMigratingOut) {
			select {
			case msg := <-core.priMessageBox:
				actorHandleMsg(a, msg)
			case <-core.messageNotify:
			case <-core.sigStop:
				break actor_loop_for
			}
			continue
		}

		// 处理消息, 等待前.
		if msg, ok := core.messageBox.Dequeue(); ok {
			core.waitMessage.Store(false)
			actorHandleMsg(a, msg)
			size := core.messageBox.Size()
			if size <= 0 {
				core.resetRecycleTimer(false)
			}
			core.resetMailboxHighWater(size)
			continue
		}

		core.waitMessage.Store(true)

		// 处理消息, 等待后.
		if msg, ok := core.messageBox.Dequeue(); ok {
			core.waitMessage.Store(false)
			actorHandleMsg(a, msg)
			size := core.messageBox.Size()
			if size <= 0 {
				core.resetRecycleTimer(false)
			}
			core.resetMailboxHighWater(size)
			continue
		}

		// 等待新消息的到来.
		select {
		case msg := <-core.priMessageBox:
			actorHandleMsg(a, msg)
		case <-core.messageNotify:
		case <-core.sigStop:
			break actor_loop_for
		}
	}

	// 停机处理.
	for {
		// 清空信箱.
		if a.core().service().isRunning() {
			actorDrain(a, nil)
		} else {
			actorDrain(a, ErrCodeServiceStopped)
		}

		// 检查是否可以停止.
		if conti, err := actorCheckCouldStopped(a); err != nil {
			core.getLogger().ErrorFields("check could stopped failed", lfdError(err))
		} else if conti {
			runtime.Gosched()
			continue
		}

		actorStopped(a)
		return
	}
}

// actorStopWithErr 因为错误 err 停机.
func actorStopWithErr(a actorImpl, err error) {
	core := a.core()

	if stopErr := core.stopWithErr(); stopErr != nil {
		core.getLogger().ErrorFields("stopWithErr failed", lfdError(stopErr))
		return
	}

	// 清空信箱.
	actorDrain(a, err)

	actorStopped(a)
}

// actorCheckCouldStopped 检查 Actor 是否能够停机.
// 若 Actor 被引用, 或有消息没处理完, 或存在未完成的异步调用,
// conti 返回 true, 表示需要继续等待; 否则 conti 返回 false, 表示可以停机.
// 若检查状态失败, 返回相应错误.
func actorCheckCouldStopped(a actorImpl) (conti bool, err error) {
	core := a.core()

	if err := core.lockState(actorStateStopping, true); err != nil {
		return false, err
	}

	defer core.unlock(true)

	if core.refCount > 0 {
		return true, nil
	}
	if len(core.priMessageBox) > 0 || core.messageBox.Size() > 0 {
		return true, nil
	}
	if len(core.asyncCalls) > 0 {
		return true, nil
	}

	return false, nil
}

// actorStopped Actor 最终停机逻辑.
func actorStopped(a actorImpl) {
	core := a.core()
	svc := core.service()

	// 注销 Actor.
	actorUnregister(a)

	// 注销存续定时器.
	if core.keepAliveTimerId != TimerIdNone {
		core.StopTimer(core.keepAliveTimerId)
		core.keepAliveTimerId = TimerIdNone
	}

	a.stopped()
	// 上报信箱释放, 供监控清理按 Actor 实例维度采集的指标。
	svc.monitorMailboxReleased(core.category, core.id)
	svc.onActorStopped(a)
}

// actorUnregister 注销 Actor.
func actorUnregister(a actorImpl) {
	core := a.core()
	svc := core.service()
	reg := svc.getCfg().Handler.GetActorRegistry()

	// 若设置 actorFlagShutdown 标志, 或服务即将停机. 直接注销.
	// 否则, 使其在注册表中再存续一小段时间, 方便再次唤醒.
	if core.hasFlag(actorFlagShutdown) || !svc.isRunning() {
		if err := reg.UnregisterActor(ActorUnregisterParams{
			UID:     core.ActorUID(),
			NodeId:  svc.nodeId(),
			LeaseId: core.leaseID,
		}); err != nil {
			core.getLogger().ErrorFields("unregister actor failed", lfdError(err))
		}
	} else {
		if err := reg.KeepActorAlive(ActorKeepAliveParams{
			UID:     core.ActorUID(),
			NodeId:  svc.nodeId(),
			LeaseId: core.leaseID,
			TTL:     actorUnregisterThreshold,
		}); err != nil {
			core.getLogger().ErrorFields("unregister actor by keep alive failed", lfdError(err))
		}
	}
}

// actorDrain Actor 清空消息.
func actorDrain(a actorImpl, err error) {
	core := a.core()
	drained := false
	for !drained {
		// 处理优先信箱
		for !drained {
			select {
			case msg := <-core.priMessageBox:
				actorHandleMsg(a, msg)
			default:
				drained = true
			}
		}

		// 处理信箱
		if msg, ok := core.messageBox.Dequeue(); ok {
			if err == nil {
				actorHandleMsg(a, msg)
			} else {
				actorHandleMsgErr(a, msg, err)
			}
			drained = false
		} else if core.messageBox.Size() > 0 {
			drained = false
		}
	}
}

// actorHandleMsg Actor 处理消息.
func actorHandleMsg(a actorImpl, msg message) {
	defer recoverAndLog("actor handle msg panic", a.core().getLogger(), func() {
		a.core().service().monitorActorPanic(a.core().category)
	})

	// 迁移中的消息需要优先经过迁移状态机分流，
	// 避免业务处理与迁移转发/回滚流程互相打架。
	if a.core().handleMigrationMsg(a, msg) {
		msg.release(a)
		return
	}

	msg.handle(a)
	msg.release(a)
}

// actorHandleMsgErr Actor 处理消息错误.
func actorHandleMsgErr(a actorImpl, msg message, err error) {
	defer recoverAndLog("actor handle msg err panic", a.core().getLogger(), func() {
		a.core().service().monitorActorPanic(a.core().category)
	})
	msg.handleError(a, err)
	msg.release(a)
}

// actorOnRecycle Actor 回收定时器回调.
func actorOnRecycle(args ActorTimerArgs) {
	a := args.Actor.(actorImpl)
	if args.TID != a.core().recycleTimerId {
		return
	}

	if err := a.stop(false); err != nil {
		a.core().getLogger().ErrorFields("stop failed on recycle", lfdError(err))
	}
}

// actorOnKeepAlive Actor 存续定时器回调.
func actorOnKeepAlive(args ActorTimerArgs) {
	a := args.Actor.(actorImpl)
	core := a.core()
	svc := core.service()
	reg := svc.getCfg().Handler.GetActorRegistry()
	if err := reg.KeepActorAlive(ActorKeepAliveParams{
		UID:     core.ActorUID(),
		NodeId:  svc.nodeId(),
		TTL:     svc.getCfg().RegistryTTL,
		LeaseId: core.leaseID,
	}); err != nil {
		core.getLogger().ErrorFields("keepalive actor failed", lfdError(err))
	}
}

var (
	// errActorBeReferenced 表示 Actor 被引用.
	errActorBeReferenced = errors.New("gactor: actor be referenced")

	// errActorNotBeReferenced 表示 Actor 未被引用.
	errActorNotBeReferenced = errors.New("gactor: actor not be referenced")

	// errActorNotStarted 表示 Actor 未启动.
	errActorNotStarted = errors.New("gactor: actor not started")

	// errActorStarted 表示 Actor 已启动.
	errActorStarted = errors.New("gactor: actor started")

	// errActorStopping 表示 Actor 正在停机.
	errActorStopping = errors.New("gactor: actor stopping")

	// errActorStopped 表示 Actor 已停机.
	errActorStopped = errors.New("gactor: actor stopped")

	// errActorMessageNotDrained 表示 Actor 消息未被处理完.
	errActorMessageNotDrained = errors.New("gactor: actor message not drained")

	// errActorHasAsyncCalls 表示 Actor 有未完成的异步调用.
	errActorHasAsyncCalls = errors.New("gactor: actor has async calls")
)

// ErrIsActorStop error 是否表示 Actor 停机.
func ErrIsActorStop(err error) bool {
	return errors.Is(err, errActorStopping) || errors.Is(err, errActorStopped)
}

const (
	actorStateInit     = 0 // 初始状态.
	actorStateStarted  = 1 // 已启动.
	actorStateStopping = 2 // 正在停机.
	actorStateStopped  = 3 // 已停机.
)

// actorStateErrs Actor State error 映射.
var actorStateErrs = map[int8]error{
	actorStateInit:     errActorNotStarted,
	actorStateStarted:  errActorStarted,
	actorStateStopping: errActorStopping,
	actorStateStopped:  errActorStopped,
}

func actorStateErr(state int8) error {
	err, ok := actorStateErrs[state]
	if !ok {
		panic(fmt.Sprintf("gactor: invalid actor state %d", state))
	}
	return err
}

const (
	// actorFlagShutdown 表示 Actor 停止时, 直接注销 Actor, 否则, 刷新 Actor TTL, 确保
	// 在一小段时间内, 其还能在当前实例上被唤醒.
	actorFlagShutdown = int8(1 << 0)
	// actorFlagMigratingOut 表示源 Actor 已发出迁移开始包，正在等待目标节点结果。
	actorFlagMigratingOut = int8(1 << 1)
	// actorFlagMigrated 表示源 Actor 已迁移完成，但本地实例仍保留转发职责。
	actorFlagMigrated = int8(1 << 2)
	// actorFlagMigrationDraining 表示源 Actor 正在等待异步闭环完成，再正式发起迁移。
	actorFlagMigrationDraining = int8(1 << 3)
)

// actorAsyncCall Actor 异步调用.
type actorAsyncCall struct {
	f          ActorFunc // 异步调用方法.
	cbctx      any       // 回调上下文.
	timeoutTid TimerId   // 超时定时器ID.
}

// actorMigrationRuntime 维护 Actor 迁移阶段的运行时上下文。
// 这里同时承载源侧等待迁移结果所需的信息，以及目标侧接收转发所需的来源信息。
type actorMigrationRuntime struct {
	resultTimerID         TimerId // 迁移结果等待定时器.
	retryTimerID          TimerId // 迁移失败后的重试定时器.
	retryAttempts         uint32  // 当前迁移轮次已执行的重试次数.
	waitingForSlot        bool    // 是否等待 Service 的迁移并发槽位，不属于失败重试。
	startSeq              uint32  // 迁移开始包序号.
	acceptedSourceNodeID  string  // 目标侧接收转发时绑定的源节点。
	acceptedSourceLeaseID string  // 目标侧接收转发时绑定的源租约。
}

// actorCore Actor 内部核心实现.
type actorCore struct {
	*actorDefineBase                           // 集成 actorDefineBase.
	id               ActorID                   // Actor 分类实例ID.
	leaseID          string                    // 租约ID.
	svc              *Service                  // 隶属的 Service.
	priMessageBox    chan message              // 优先信箱，用于处理高优先级消息.
	messageBox       *gmpsc.Queue[message]     // 信箱.
	mboxHighWater    atomic.Bool               // 普通信箱是否已越过水位线(边沿触发去抖).
	priBoxBlocked    atomic.Bool               // 优先信箱阻塞去抖标志.
	messageNotify    chan struct{}             // 信箱通知.
	waitMessage      atomic.Bool               // 是否等待消息.
	asyncCallId      uint32                    // 异步调用ID.
	asyncCalls       map[uint32]actorAsyncCall // 异步调用.
	pendingAsyncRPC  int                       // 未闭环的异步 RPC 数量.
	sigStop          chan struct{}             // 停机信号.
	logger           glog.Logger               // 日志工具.

	mtx              sync.RWMutex           // 读写锁.
	state            int8                   // 状态.
	flag             int8                   // 标志.
	refCount         int                    // 引用计数. 当引用计数大于 0 时，Actor 不会被回收.
	recycleTimerId   TimerId                // 回收定时器ID.
	keepAliveTimerId TimerId                // 存续定时器ID.
	migration        *actorMigrationRuntime // 迁移运行时上下文，按需初始化。
}

// newActorCore 构造 actorCore.
func newActorCore(ad *actorDefineBase, id ActorID, leaseId string, svc *Service) *actorCore {
	a := &actorCore{
		actorDefineBase: ad,
		id:              id,
		leaseID:         leaseId,
		svc:             svc,
		priMessageBox:   make(chan message, ad.priMessageBoxSize),
		messageBox:      gmpsc.NewQueue[message](256, ad.messageBoxSize),
		messageNotify:   make(chan struct{}, 1),
		sigStop:         make(chan struct{}),
		logger: svc.oriLogger.Named("actor").
			WithFields(lfdCategoryName(ad.name), lfdId(id)),
		state:    actorStateInit,
		refCount: 0,
	}
	return a
}

// checkMailboxHighWater 检查普通信箱是否越过水位线并上报(边沿触发, 仅在首次越过时上报).
func (a *actorCore) checkMailboxHighWater() {
	mark := a.mailboxHighWaterMark
	if mark <= 0 {
		return
	}

	if size := a.messageBox.Size(); size >= mark {
		if a.mboxHighWater.CompareAndSwap(false, true) {
			a.svc.monitorMailboxLength(a.category, a.id, size)
			a.svc.monitorMailboxHighWater(a.category, a.id)
		}
	}
}

// resetMailboxHighWater 当普通信箱回落到复位水位线及以下时复位水位线标志.
func (a *actorCore) resetMailboxHighWater(size int64) {
	if size > a.mailboxResetWaterMark {
		return
	}

	if a.mboxHighWater.Swap(false) {
		a.svc.monitorMailboxLength(a.category, a.id, size)
	}
}

// checkPriBoxBlocked 检查优先信箱是否阻塞并上报(去抖, 仅在由未阻塞转为阻塞时上报一次).
func (a *actorCore) checkPriBoxBlocked() {
	if len(a.priMessageBox) >= cap(a.priMessageBox) {
		if a.priBoxBlocked.CompareAndSwap(false, true) {
			a.svc.monitorPriMailboxBlocked(a.category, a.id, len(a.priMessageBox))
		}
	} else {
		a.priBoxBlocked.Store(false)
	}
}

// sendPriMessageBox 向优先信箱发送消息, 发送前检查是否阻塞.
func (a *actorCore) sendPriMessageBox(msg message) {
	a.checkPriBoxBlocked()
	a.priMessageBox <- msg
}

func (a *actorCore) core() *actorCore {
	return a
}

// ensureMigrationRuntime 返回可写的迁移运行时上下文。
// 迁移只会发生在少数 Actor 上，因此这里采用懒初始化降低常规场景的常驻开销。
func (a *actorCore) ensureMigrationRuntime() *actorMigrationRuntime {
	if a.migration == nil {
		a.migration = &actorMigrationRuntime{}
	}
	return a.migration
}

// migrationRuntime 返回只读迁移运行时上下文。
func (a *actorCore) migrationRuntime() *actorMigrationRuntime {
	return a.migration
}

func (a *actorCore) Category() ActorCategory {
	return a.category
}

func (a *actorCore) ActorUID() ActorUID {
	return ActorUID{
		Category: a.category,
		ID:       a.id,
	}
}

// lockState 锁定状态.
func (a *actorCore) lockState(needState int8, read bool) error {
	if read {
		a.mtx.RLock()
	} else {
		a.mtx.Lock()
	}

	state := a.state
	if state == needState {
		return nil
	}

	if read {
		a.mtx.RUnlock()
	} else {
		a.mtx.Unlock()
	}

	return actorStateErr(state)
}

// lockNotStopped 锁定未停止状态.
func (a *actorCore) lockNotStopped(read bool) error {
	if read {
		a.mtx.RLock()
	} else {
		a.mtx.Lock()
	}

	state := a.state
	if state == actorStateStarted || state == actorStateStopping {
		return nil
	}

	if read {
		a.mtx.RUnlock()
	} else {
		a.mtx.Unlock()
	}

	return actorStateErr(state)
}

// unlock 解锁.
func (a *actorCore) unlock(read bool) {
	if read {
		a.mtx.RUnlock()
	} else {
		a.mtx.Unlock()
	}
}

// isRunning 返回是否运行中.
func (a *actorCore) isRunning() bool {
	a.mtx.RLock()
	defer a.mtx.RUnlock()
	return a.state == actorStateStarted
}

// checkStarted 检查是运行中.
func (a *actorCore) checkStarted() error {
	if err := a.lockState(actorStateStarted, true); err != nil {
		return err
	}
	a.unlock(true)
	return nil
}

// checkNotStopped 检查是否未停止.
func (a *actorCore) checkNotStopped() error {
	if err := a.lockNotStopped(true); err != nil {
		return err
	}
	a.unlock(true)
	return nil
}

// updateFlag 更新跨 goroutine 读取的运行标志。
func (a *actorCore) updateFlag(flag int8, set bool) {
	a.mtx.Lock()
	defer a.mtx.Unlock()
	a.updateFlagLocked(flag, set)
}

// updateFlagLocked 在已持有 a.mtx 写锁时更新运行标志。
func (a *actorCore) updateFlagLocked(flag int8, set bool) {
	if set {
		a.flag |= flag
	} else {
		a.flag &= ^flag
	}
}

// hasFlag 返回是否有标志.
func (a *actorCore) hasFlag(flag int8) bool {
	a.mtx.RLock()
	defer a.mtx.RUnlock()
	return a.flag&flag != 0
}

func (a *actorCore) isMigrationDraining() bool {
	return a.hasFlag(actorFlagMigrationDraining)
}

func (a *actorCore) isMigratingOut() bool {
	return a.hasFlag(actorFlagMigratingOut)
}

func (a *actorCore) isMigrated() bool {
	return a.hasFlag(actorFlagMigrated)
}

// getLogger 返回 getLogger.
func (a *actorCore) getLogger() glog.Logger {
	return a.logger
}

// service 返回 Service.
func (a *actorCore) service() *Service {
	return a.svc
}

// start 启动.
func (a *actorCore) start() error {
	if err := a.lockState(actorStateInit, false); err != nil {
		return err
	}
	defer a.unlock(false)

	// 更新状态.
	a.state = actorStateStarted

	return nil
}

// stop 开始停机逻辑.
func (a *actorCore) stop(shutdown bool) error {
	if err := a.lockState(actorStateStarted, false); err != nil {
		return err
	}
	defer a.unlock(false)

	// 不用管引用计数.

	// 开始停机.
	a.state = actorStateStopping
	if shutdown {
		a.updateFlagLocked(actorFlagShutdown, true)
	}
	close(a.sigStop)
	return nil
}

// stopWithErr 因为错误停机.
func (a *actorCore) stopWithErr() error {
	// 锁定状态.
	if err := a.lockState(actorStateStarted, false); err != nil {
		return err
	}
	a.state = actorStateStopping
	a.unlock(false)
	return nil
}

// getStopReason 根据最终状态实时推导 OnStop 的原因。
// Service 停机优先于迁移回收，避免业务将停机过程错误当作正常迁移完成。
func (a *actorCore) getStopReason() ActorStopReason {
	if a.hasFlag(actorFlagShutdown) {
		return ActorStopReasonShutdown
	}
	if a.hasFlag(actorFlagMigrated) {
		return ActorStopReasonMigrated
	}
	return ActorStopReasonNormal
}

// stopped 最终停机逻辑.
func (a *actorCore) stopped(f func()) {
	if err := a.lockState(actorStateStopping, false); err != nil {
		a.getLogger().ErrorFields("lock state failed when stopped", lfdError(err))
		return
	}
	a.svc = nil
	close(a.priMessageBox)
	a.priMessageBox = nil
	a.messageBox.Close()
	a.messageBox = nil
	close(a.messageNotify)
	a.messageNotify = nil
	a.sigStop = nil
	if f != nil {
		f()
	}
	a.state = actorStateStopped
	a.unlock(false)
}

// ref 引用.
func (a *actorCore) ref() error {
	if err := a.lockNotStopped(false); err != nil {
		return err
	}
	defer a.unlock(false)

	a.refCount += 1
	return nil
}

// ref 解除引用.
func (a *actorCore) deref() error {
	if err := a.lockNotStopped(false); err != nil {
		return err
	}
	defer a.unlock(false)

	if a.refCount <= 0 {
		return errActorNotBeReferenced
	}

	a.refCount -= 1

	return nil
}

// receiveMessage 接收消息.
func (a *actorCore) receiveMessage(msg message) error {
	if err := a.checkStarted(); err != nil {
		return err
	}

	// 迁移结果需要在 draining/migratingOut 阶段继续推进状态机，
	// 因此直接进入优先信箱，避免被普通信箱阻塞。
	if _, ok := msg.(*messageMigrationResult); ok {
		begin := time.Now()
		a.sendPriMessageBox(msg)
		if d := time.Since(begin); d > a.svc.getCfg().QueueWriteTimeAlarmThreshold {
			a.getLogger().Warnf("receive priority migration message cost:%dms", d.Milliseconds())
		}
		return nil
	}

	if !a.messageBox.Enqueue(msg) {
		a.svc.monitorMailboxFull(a.category, a.id)
		return ErrCodeActorBusy
	}

	a.checkMailboxHighWater()

	if a.waitMessage.Load() {
		select {
		case a.messageNotify <- struct{}{}:
		default:
		}
	}

	return nil
}

// receiveCompletedAsyncRPC 接收已完成的异步 RPC 调用.
func (a *actorCore) receiveCompletedAsyncRPC(resp RPCResp, cb ActorRPCFunc) error {
	if err := a.checkNotStopped(); err != nil {
		return err
	}

	msg := newMessageCompletedAsyncRPC(resp.payload, resp.err, cb, resp.ctx)
	begin := time.Now()
	a.sendPriMessageBox(msg)
	if d := time.Since(begin); d > a.svc.getCfg().QueueWriteTimeAlarmThreshold {
		a.getLogger().Warnf("receiveCompletedAsyncRPC cost:%dms", d.Milliseconds())
	}
	return nil
}

// resetRecycleTimer 重置回收定时器.
func (a *actorCore) resetRecycleTimer(stop bool) {
	if !a.needRecycle() {
		return
	}

	if a.recycleTimerId != TimerIdNone {
		a.StopTimer(a.recycleTimerId)
		a.recycleTimerId = TimerIdNone
	}

	if !stop {
		a.recycleTimerId = a.StartTimer(a.recycleTime, false, actorOnRecycle, nil)
	}
}

// StartTimer 启动定时器.
func (a *actorCore) StartTimer(d time.Duration, periodic bool, cb ActorTimerFunc, cbctx any) TimerId {
	return a.startTimer(d, periodic, cb, cbctx, false)
}

// startTimer 启动定时器.
// notStopped 是否在未停止时启动.
func (a *actorCore) startTimer(d time.Duration, periodic bool, cb ActorTimerFunc, cbctx any, notStopped bool) TimerId {
	if notStopped {
		if err := a.checkNotStopped(); err != nil {
			return TimerIdNone
		}
	} else {
		if err := a.checkStarted(); err != nil {
			return TimerIdNone
		}
	}
	return a.svc.startActorTimer(a.ActorUID(), d, periodic, cb, cbctx, notStopped)
}

// StopTimer 停止定时器.
func (a *actorCore) StopTimer(tid TimerId) {
	a.svc.StopTimer(tid)
}

// receiveTriggerdTimer 接收已触发的定时器.
func (a *actorCore) receiveTriggerdTimer(tid TimerId, cb ActorTimerFunc, cbctx any) {
	if a.checkStarted() != nil {
		return
	}
	allowMigrationTimer := isMigrationTimerArgs(cbctx)
	if !allowMigrationTimer && (a.isMigrationDraining() || a.isMigratingOut() || a.isMigrated()) {
		return
	}

	msg := newMessageTriggeredTimer(tid, cb, cbctx)
	begin := time.Now()
	a.checkPriBoxBlocked()
	select {
	case a.priMessageBox <- msg:
		if d := time.Since(begin); d > a.svc.getCfg().QueueWriteTimeAlarmThreshold {
			a.getLogger().Warnf("receive triggerd timer cost:%dms", d.Milliseconds())
		}
		return
	case <-a.sigStop:
		return
	}
}

func isMigrationTimerArgs(args any) bool {
	switch args.(type) {
	case migrationResultTimerArgs, migrationRetryTimerArgs:
		return true
	default:
		return false
	}
}

// receiveAsyncCall 接收异步调用参数.
func (a *actorCore) receiveAsyncCall(id uint32, value any, err error) error {
	if checkErr := a.checkNotStopped(); checkErr != nil {
		return checkErr
	}
	if a.isMigrated() {
		return ErrCodeMigrationInProgress
	}

	msg := newMessageAsyncCall(id, value, err)
	begin := time.Now()
	a.sendPriMessageBox(msg)
	if d := time.Since(begin); d > a.svc.getCfg().QueueWriteTimeAlarmThreshold {
		a.getLogger().Warnf("receiveAsyncCall cost:%dms", d.Milliseconds())
	}
	return nil
}

// invokeAsyncCall 调用异步调用.
func (a *actorCore) invokeAsyncCall(ai actorImpl, id uint32, value any, err error) {
	if checkErr := a.checkNotStopped(); checkErr != nil {
		return
	}
	if a.asyncCalls == nil {
		return
	}
	asyncCall, ok := a.asyncCalls[id]
	if !ok {
		return
	}
	delete(a.asyncCalls, id)
	if len(a.asyncCalls) == 0 {
		a.asyncCalls = nil
	}
	if !errors.Is(err, ErrTimeout) {
		a.StopTimer(asyncCall.timeoutTid)
	}
	asyncCall.f(ActorFuncArgs{Actor: ai, CbCtx: asyncCall.cbctx, Value: value, Err: err})
}

// RPCWithDeadline 发起同步 RPC 调用.
// deadline 为超时时间.
func (a *actorCore) RPCWithDeadline(to ActorUID, params, reply any, deadline time.Time) error {
	return a.svc.rpcWithDeadline(a.ActorUID(), to, params, reply, deadline)
}

// RPCWithTimeout 发起同步 RPC 调用.
// timeout 为超时间隔.
func (a *actorCore) RPCWithTimeout(to ActorUID, params, reply any, timeout time.Duration) error {
	return a.svc.rpcWithTimeout(a.ActorUID(), to, params, reply, timeout)
}

// RPC 发起同步 RPC 调用.
// 使用配置的默认超时间隔.
func (a *actorCore) RPC(to ActorUID, params, reply any) error {
	return a.svc.rpc(a.ActorUID(), to, params, reply)
}

// RPCWithContext 发起同步 RPC 调用.
// 超时 deadline 从 ctx 获取，若未设置, 使用默认超时时间.
func (a *actorCore) RPCWithContext(ctx context.Context, to ActorUID, params, reply any) error {
	return a.svc.rpcWithContext(ctx, a.ActorUID(), to, params, reply)
}

// cbctxAsyncRPC 构造异步 RPC 回调上下文.
func (a *actorCore) cbctxAsyncRPC(cb ActorRPCFunc, cbctx any) *kv.M {
	return NewCbCtx(cbctxKeyUID, a.ActorUID(), cbctxKeySvc, a.svc, cbctxKeyCallback, cb, cbctxKeyCbCtx, cbctx)
}

// actorAsyncRPCCallback Actor 异步 RPC 回调.
func actorAsyncRPCCallback(resp RPCResp) {
	cbctx := resp.ctx.(*kv.M)
	defer CbCtxRelease(cbctx)
	svc := cbctxKeySvc.Must(cbctx)
	uid := cbctxKeyUID.Must(cbctx)
	cb := cbctxKeyCallback.Must(cbctx)
	innerCbCtx := cbctxKeyCbCtx.Must(cbctx)

	if actor, err := svc.getActor(uid); err != nil {
		svc.freeBuffer(resp.payload)
		svc.getLogger().ErrorFields("get actor failed inside actorAsyncRPCFunc", svc.lfdActorUID("uid", uid), lfdError(err))
		return
	} else if actor == nil {
		svc.freeBuffer(resp.payload)
		svc.getLogger().WarnFields("actor not found inside actorAsyncRPCFunc", svc.lfdActorUID("uid", uid))
	} else {
		defer actor.core().deref()
		if err := actor.core().receiveCompletedAsyncRPC(RPCResp{
			svc:     resp.svc,
			ctx:     innerCbCtx,
			payload: resp.payload,
			err:     resp.err,
		}, cb.(ActorRPCFunc)); err != nil {
			svc.freeBuffer(resp.payload)
			actor.core().getLogger().ErrorFields("receive async rpc call failed", lfdError(err))
		}
	}
}

// AsyncRPCWithDeadline 发起异步 RPC 调用.
// deadline 为超时时间.
func (a *actorCore) AsyncRPCWithDeadline(to ActorUID, params any, cb ActorRPCFunc, cbctx any, deadline time.Time) error {
	if err := a.ref(); err != nil {
		return err
	}

	cbctx = a.cbctxAsyncRPC(cb, cbctx)
	if err := a.svc.asyncRPCWithDeadline(a.ActorUID(), to, params, actorAsyncRPCCallback, cbctx, deadline); err != nil {
		CbCtxRelease(cbctx.(*kv.M))
		_ = a.deref()
		return err
	}

	a.pendingAsyncRPC++

	return nil
}

// AsyncRPCWithTimeout 发起异步 RPC 调用.
// timeout 为超时间隔.
func (a *actorCore) AsyncRPCWithTimeout(to ActorUID, params any, cb ActorRPCFunc, cbctx any, timeout time.Duration) error {
	return a.AsyncRPCWithDeadline(to, params, cb, cbctx, time.Now().Add(timeout))
}

// AsyncRPC 发起异步 RPC 调用.
// 使用配置的默认超时间隔.
func (a *actorCore) AsyncRPC(to ActorUID, params any, cb ActorRPCFunc, cbctx any) error {
	return a.AsyncRPCWithDeadline(to, params, cb, cbctx, time.Now().Add(a.svc.cfg.DefRPCTimeout))
}

// AsyncRPCWithContext 发起异步 RPC 调用.
// 超时 deadline 从 ctx 获取，若未设置, 使用默认超时时间.
func (a *actorCore) AsyncRPCWithContext(ctx context.Context, to ActorUID, params any, cb ActorRPCFunc, cbctx any) error {
	if err := a.ref(); err != nil {
		return err
	}

	cbctx = a.cbctxAsyncRPC(cb, cbctx)
	if err := a.svc.asyncRPCWithContext(ctx, a.ActorUID(), to, params, actorAsyncRPCCallback, cbctx); err != nil {
		CbCtxRelease(cbctx.(*kv.M))
		_ = a.deref()
		return err
	}

	a.pendingAsyncRPC++

	return nil
}

// Cast 投递消息.
func (a *actorCore) Cast(to ActorUID, payload any) error {
	return a.svc.cast(a.ActorUID(), to, payload)
}

// Forward 向目标 Actor 透传未编码业务消息.
func (a *actorCore) Forward(to ActorUID, payload any) error {
	return a.svc.forward(a.ActorUID(), to, payload)
}

// actorFuncCaller 回调函数调用函数.
type actorFuncCaller struct {
	svc *Service // 所属服务
	uid ActorUID // Actor ID
	id  uint32   // 异步调用 ID
}

var poolOfActorFuncCaller = &sync.Pool{
	New: func() any {
		return &actorFuncCaller{}
	},
}

func newActorFuncCaller(svc *Service, uid ActorUID, id uint32) *actorFuncCaller {
	c := poolOfActorFuncCaller.Get().(*actorFuncCaller)
	c.svc = svc
	c.uid = uid
	c.id = id
	return c
}

func (c *actorFuncCaller) invoke(value any, err error) error {
	defer c.release()
	return c.svc.asyncCallActorFunc(c.uid, c.id, value, err)
}

func (c *actorFuncCaller) release() {
	c.svc = nil
	poolOfActorFuncCaller.Put(c)
}

// nextAsyncCallId 获取下一个异步调用 ID.
func (a *actorCore) nextAsyncCallId() uint32 {
	a.asyncCallId++
	return a.asyncCallId
}

// asyncCall 发起异步调用.
func (a *actorCore) asyncCall(ai actorImpl, f ActorFunc, cbctx any, timeout time.Duration) (ActorAsyncCaller, error) {
	if err := a.checkNotStopped(); err != nil {
		return nil, err
	}
	if a.isMigrated() || a.isMigratingOut() {
		return nil, ErrCodeMigrationInProgress
	}

	callId := a.nextAsyncCallId()
	timeoutTid := a.startTimer(timeout, false, ai.onAsyncCallTimeout, callId, true)
	if timeoutTid == TimerIdNone {
		return nil, errActorStopped
	}

	if a.asyncCalls == nil {
		a.asyncCalls = make(map[uint32]actorAsyncCall)
	}
	a.asyncCalls[callId] = actorAsyncCall{
		f:          f,
		cbctx:      cbctx,
		timeoutTid: timeoutTid,
	}
	return newActorFuncCaller(a.svc, a.ActorUID(), callId).invoke, nil
}

// actor Actor 内部实现.
type actor struct {
	*actorCore
	behavior ActorBehavior
}

func (a *actor) start() error {
	return actorStart(a)
}

func (a *actor) stopped() {
	if err := a.Behavior().OnStop(ActorStopContext{Reason: a.getStopReason()}); err != nil {
		a.getLogger().ErrorFields("OnStop failed", lfdError(err))
		a.service().monitorActorOnStopErr(a.category)
	} else {
		a.getLogger().DebugFields("OnStop")
	}

	a.actorCore.stopped(a.onStopped)
}

func (a *actor) onStopped() {
	a.behavior = nil
}

func (a *actor) Behavior() ActorBehavior {
	return a.behavior
}

func (a *actor) AsyncCall(f ActorFunc, cbctx any, timeout time.Duration) (ActorAsyncCaller, error) {
	return a.actorCore.asyncCall(a, f, cbctx, timeout)
}

func (a *actor) onAsyncCallTimeout(args ActorTimerArgs) {
	a.invokeAsyncCall(args.Ctx.(uint32), nil, ErrTimeout)
}

func (a *actor) invokeAsyncCall(id uint32, value any, err error) {
	a.actorCore.invokeAsyncCall(a, id, value, err)
}

// cactor CActor 内部实现.
type cactor struct {
	*actorCore
	behavior CActorBehavior
	session  ActorSession
}

func (a *cactor) stopped() {
	// 迁移回收时会话已经由目标 Actor 接管，源端不能再通知 agent 断开。
	if !a.isMigrated() {
		a.Disconnect()
	}

	if err := a.Behavior().OnStop(ActorStopContext{Reason: a.getStopReason()}); err != nil {
		a.getLogger().ErrorFields("OnStop failed", lfdError(err))
	} else {
		a.getLogger().DebugFields("OnStop")
	}

	a.actorCore.stopped(a.onStopped)
}

func (a *cactor) onStopped() {
	a.behavior = nil
}

func (a *cactor) Behavior() ActorBehavior {
	return a.behavior
}

func (a *cactor) AsyncCall(f ActorFunc, cbctx any, timeout time.Duration) (ActorAsyncCaller, error) {
	return a.actorCore.asyncCall(a, f, cbctx, timeout)
}

func (a *cactor) onAsyncCallTimeout(args ActorTimerArgs) {
	a.invokeAsyncCall(args.Ctx.(uint32), nil, ErrTimeout)
}

func (a *cactor) invokeAsyncCall(id uint32, value any, err error) {
	a.actorCore.invokeAsyncCall(a, id, value, err)
}

func (a *cactor) Session() ActorSession {
	return a.session
}

func (a *cactor) start() error {
	return actorStart(a)
}

func (a *cactor) updateSession(session ActorSession) {
	if a.session.IsConnected() {
		if a.session == session {
			return
		}
		a.Disconnect()
	}

	a.getLogger().DebugFields("connect", lfdSession(session))
	a.session = session
	a.behavior.OnConnected()
}

// PushRawMessage 向客户端推送消息.
func (a *cactor) PushRawMessage(payload any) error {
	if a.session.NodeId == "" {
		return ErrCodeActorNotConnected
	}
	return a.svc.sendRemotePacket(a.session.NodeId, newRawPushHead(a.service().genSeq(), a.id, a.session.SID), payload)
}

// pushRawPayload 向客户端直推已编码 payload.
// 该能力仅供框架内部透传链路使用，不对外暴露到 CActor 接口.
func (a *cactor) pushRawPayload(payload []byte) error {
	if a.session.NodeId == "" {
		return ErrCodeActorNotConnected
	}
	return a.svc.sendRemoteRawPacket(a.session.NodeId, newRawPushHead(a.service().genSeq(), a.id, a.session.SID), payload)
}

// Disconnect 端开与客户端的连接.
func (a *cactor) Disconnect() {
	if !a.session.IsConnected() {
		return
	}

	if err := a.svc.sendRemotePacket(a.session.NodeId, newDisconnectHead(a.svc.genSeq(), a.id, a.session.SID), nil); err != nil {
		a.getLogger().ErrorFields("send disconnect packet failed", lfdSession(a.session), lfdError(err))
	} else {
		a.getLogger().DebugFields("disconnect", lfdSession(a.session))
	}

	a.session.reset()
	a.behavior.OnDisconnected()
}

// onDisconnect 处理客户端端开链接.
func (a *cactor) onDisconnect(session ActorSession) {
	if session != a.session {
		return
	}
	a.getLogger().Debug("onDisconnect")
	a.session.reset()
	a.behavior.OnDisconnected()
}
