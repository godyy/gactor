package gactor

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	pkgerrors "github.com/pkg/errors"
)

// DefaultMailboxWaterLevel 普通信箱积压水位线的默认比例.
const DefaultMailboxWaterLevel = 0.5

// defaultMailboxResetWaterLevelRatio 复位水位线相对触发水位线的默认比例.
const defaultMailboxResetWaterLevelRatio = 0.5

// ActorDefine Actor 定义接口.
type ActorDefine interface {
	// Name Actor 名称.
	Name() string

	// Category Actor 类别.
	Category() ActorCategory

	// init 初始化配置, 验证数据是否有效.
	init() error

	// base 返回基础数据.
	base() *actorDefineBase

	// createActor 创建 Actor.
	createActor(svc *Service, id ActorID, leaseId string) actorImpl

	// isForwardSupported 是否支持透传消息.
	isForwardSupported() bool
}

// actorDefineSet Actor 定义集合.
type actorDefineSet struct {
	defineMap      map[ActorCategory]ActorDefine // Actor 定义.
	priorityList   []int                         // 优先级列表.
	priority2Index map[int]int                   // 优先级索引.
}

func newActorDefineSet(actorDefines []ActorDefine) *actorDefineSet {
	if len(actorDefines) == 0 {
		panic("gactor: no actor define")
	}
	defineMap := make(map[ActorCategory]ActorDefine, len(actorDefines))
	priorityList := make([]int, 0)
	priorityMap := make(map[int]bool)
	for i, actorDefine := range actorDefines {
		if err := actorDefine.init(); err != nil {
			panic(pkgerrors.WithMessagef(err, "gactor: actor define [%d]", i))
		}
		if _, ok := defineMap[actorDefine.base().category]; ok {
			panic(fmt.Sprintf("gactor: actor define [%d] of category %d already exists", i, actorDefine.base().category))
		}
		defineMap[actorDefine.base().category] = actorDefine
		if !priorityMap[actorDefine.base().priority] {
			priorityList = append(priorityList, actorDefine.base().priority)
			priorityMap[actorDefine.base().priority] = true
		}
	}
	sort.Ints(priorityList)
	priority2Index := make(map[int]int, len(priorityList))
	for i, priority := range priorityList {
		priority2Index[priority] = i
	}
	return &actorDefineSet{
		defineMap:      defineMap,
		priorityList:   priorityList,
		priority2Index: priority2Index,
	}
}

func (s *actorDefineSet) getDefine(category ActorCategory) ActorDefine {
	return s.defineMap[category]
}

func (s *actorDefineSet) getPriorityIndex(priority int) int {
	index, ok := s.priority2Index[priority]
	if !ok {
		panic(fmt.Sprintf("gactor: actor priority %d not exists", priority))
	}
	return index
}

func (s *actorDefineSet) getPriority(index int) int {
	return s.priorityList[index]
}

// actorDefineBase Actor 定义基础数据.
type actorDefineBase struct {
	// Actor 名称.
	name string

	// category 表示 Actor 的类别.
	category ActorCategory

	// priority 表示 Actor 的优先级. 值越小优先级越高.
	priority int

	// priMessageBoxSize 表示 Actor 的优先级信箱大小.
	priMessageBoxSize int

	// messageBoxSize 表示 Actor 的信箱大小.
	messageBoxSize int

	// mailboxWaterLevel 表示普通信箱积压触发水位线, 取值为占信箱容量的比例, 位于 (0,1].
	mailboxWaterLevel float64

	// mailboxResetWaterLevel 表示普通信箱积压复位水位线, 取值为占信箱容量的比例, 必须小于 mailboxWaterLevel.
	mailboxResetWaterLevel float64

	// mailboxHighWaterMark 表示普通信箱积压触发水位线对应的绝对长度.
	// 由 mailboxWaterLevel 与 messageBoxSize 推导, 同类别的全部 Actor 共享.
	mailboxHighWaterMark int64

	// mailboxResetWaterMark 表示普通信箱积压复位水位线对应的绝对长度.
	// 由 mailboxResetWaterLevel 与 messageBoxSize 推导, 同类别的全部 Actor 共享.
	mailboxResetWaterMark int64

	// recycleTime 表示 Actor 的回收时间.
	// 若大于0, Actor 空闲超过该时间后会被系统回收.
	// 否则, 不会被系统回收(适用于静态 Actor).
	recycleTime time.Duration
}

// Name Actor 名称.
func (ad *actorDefineBase) Name() string {
	return ad.name
}

// Category Actor 类别.
func (ad *actorDefineBase) Category() ActorCategory {
	return ad.category
}

func (ad *actorDefineBase) init() error {
	if ad.name == "" {
		return errors.New("name empty")
	}

	if ad.priMessageBoxSize <= 0 {
		return errors.New("priMessageBoxSize must be greater than 0")
	}

	if ad.messageBoxSize <= 0 {
		return errors.New("messageBoxSize must be greater than 0")
	}

	// 校验并规范化信箱触发/复位水位线, 并推导对应的绝对长度阈值.
	if ad.mailboxWaterLevel < 0 || ad.mailboxWaterLevel > 1 {
		return errors.New("mailboxWaterLevel must be within (0,1]")
	}
	if ad.mailboxWaterLevel == 0 {
		ad.mailboxWaterLevel = DefaultMailboxWaterLevel
	}

	if ad.mailboxResetWaterLevel < 0 {
		return errors.New("mailboxResetWaterLevel must not be negative")
	}
	if ad.mailboxResetWaterLevel == 0 {
		ad.mailboxResetWaterLevel = ad.mailboxWaterLevel * defaultMailboxResetWaterLevelRatio
	}
	if ad.mailboxResetWaterLevel >= ad.mailboxWaterLevel {
		return errors.New("mailboxResetWaterLevel must be less than mailboxWaterLevel")
	}

	ad.mailboxHighWaterMark = int64(math.Ceil(float64(ad.messageBoxSize) * ad.mailboxWaterLevel))
	ad.mailboxResetWaterMark = int64(math.Ceil(float64(ad.messageBoxSize) * ad.mailboxResetWaterLevel))

	return nil
}

// needRecycle 是否需要回收.
func (ad *actorDefineBase) needRecycle() bool {
	return ad.recycleTime > 0
}

// ActorDefineConfig Actor 定义配置.
type ActorDefineConfig struct {
	Name                   string                    // Actor 名称.
	Category               ActorCategory             // Actor 类别.
	Priority               int                       // Actor 优先级.
	PriMessageBoxSize      int                       // Actor 优先级信箱大小.
	MessageBoxSize         int                       // Actor 信箱大小.
	MailboxWaterLevel      float64                   // Actor 普通信箱积压触发水位线比例, 0 表示使用默认值.
	MailboxResetWaterLevel float64                   // Actor 普通信箱积压复位水位线比例, 0 表示使用默认值(触发线的一半).
	RecycleTime            time.Duration             // Actor 回收时间.
	BehaviorCreator        func(Actor) ActorBehavior // Actor 行为构造器.
}

// NewActorDefine 构造ActorDefine
func NewActorDefine(config ActorDefineConfig) ActorDefine {
	def := &actorDefine{
		actorDefineBase: &actorDefineBase{
			name:                   config.Name,
			category:               config.Category,
			priority:               config.Priority,
			priMessageBoxSize:      config.PriMessageBoxSize,
			messageBoxSize:         config.MessageBoxSize,
			mailboxWaterLevel:      config.MailboxWaterLevel,
			mailboxResetWaterLevel: config.MailboxResetWaterLevel,
			recycleTime:            config.RecycleTime,
		},
		behaviorCreator: config.BehaviorCreator,
	}
	return def
}

// CActorDefineConfig CActor 定义配置.
type CActorDefineConfig struct {
	Name                   string                      // Actor 名称.
	Category               ActorCategory               // Actor 类别.
	Priority               int                         // Actor 优先级.
	PriMessageBoxSize      int                         // Actor 优先级信箱大小.
	MessageBoxSize         int                         // Actor 信箱大小.
	MailboxWaterLevel      float64                     // Actor 普通信箱积压触发水位线比例, 0 表示使用默认值.
	MailboxResetWaterLevel float64                     // Actor 普通信箱积压复位水位线比例, 0 表示使用默认值(触发线的一半).
	RecycleTime            time.Duration               // Actor 回收时间, 必须指定有效时间.
	BehaviorCreator        func(CActor) CActorBehavior // Actor 行为构造器.
}

// NewCActorDefine 构造CActorDefine
func NewCActorDefine(config CActorDefineConfig) ActorDefine {
	def := &cactorDefine{
		actorDefineBase: &actorDefineBase{
			name:                   config.Name,
			category:               config.Category,
			priority:               config.Priority,
			priMessageBoxSize:      config.PriMessageBoxSize,
			messageBoxSize:         config.MessageBoxSize,
			mailboxWaterLevel:      config.MailboxWaterLevel,
			mailboxResetWaterLevel: config.MailboxResetWaterLevel,
			recycleTime:            config.RecycleTime,
		},
		behaviorCreator: config.BehaviorCreator,
	}
	return def
}

// actorDefine Actor 定义.
type actorDefine struct {
	*actorDefineBase
	behaviorCreator func(Actor) ActorBehavior
}

func (ad *actorDefine) init() error {
	if err := ad.actorDefineBase.init(); err != nil {
		return err
	}

	if ad.behaviorCreator == nil {
		return errors.New("behaviorCreator nil")
	}

	return nil
}

func (ad *actorDefine) base() *actorDefineBase {
	return ad.actorDefineBase
}

func (ad *actorDefine) createActor(svc *Service, id ActorID, leaseId string) actorImpl {
	a := &actor{
		actorCore: newActorCore(ad.actorDefineBase, id, leaseId, svc),
	}
	a.behavior = ad.behaviorCreator(a)
	return a
}

// isForwardSupported 是否支持透传消息.
func (ad *actorDefine) isForwardSupported() bool {
	return false
}

// cactorDefine CActor 定义.
type cactorDefine struct {
	*actorDefineBase
	behaviorCreator func(CActor) CActorBehavior
}

func (ad *cactorDefine) init() error {
	if err := ad.actorDefineBase.init(); err != nil {
		return err
	}

	if ad.actorDefineBase.recycleTime <= 0 {
		return errors.New("recycleTime must > 0")
	}

	if ad.behaviorCreator == nil {
		return errors.New("behaviorCreator nil")
	}

	return nil
}

func (ad *cactorDefine) base() *actorDefineBase {
	return ad.actorDefineBase
}

func (ad *cactorDefine) createActor(svc *Service, id ActorID, leaseId string) actorImpl {
	a := &cactor{
		actorCore: newActorCore(ad.actorDefineBase, id, leaseId, svc),
	}
	a.behavior = ad.behaviorCreator(a)
	return a
}

// isForwardSupported 是否支持透传消息.
func (ad *cactorDefine) isForwardSupported() bool {
	return true
}
