package mq

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"github.com/magic-lib/go-plat-utils/utils/httputil"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/redis/go-redis/v9"
	"log"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/hibiken/asynq"
	"github.com/magic-lib/go-plat-utils/conn"
	"github.com/magic-lib/go-plat-utils/conv"
	"github.com/magic-lib/go-plat-utils/goroutines"
)

// startDelay server 启动/重启的防抖延时：合并连续多次 Subscribe，避免重复重建 server
const startDelay = 200 * time.Millisecond

// defaultTaskCheckInterval worker 空闲时轮询 Redis 取任务的间隔。
// asynq v0.26.0 队列空时 sleep(taskCheckInterval/2 + jitter)（见 processor.go），默认 1s
// 调小到 100ms 后空闲平均睡 ~50ms，端到端取结果 p50 降到 ~100ms；
// 代价是给 Redis 增加轻量轮询压力（空闲 worker 约每 100ms 一次），少量 worker 可忽略。
const defaultTaskCheckInterval = 100 * time.Millisecond

// fallbackPollDelays 结果订阅可用时兜底轮询 GetTaskInfo 的阶梯式等待：第 1 次等 50ms、第 2 次 100ms、
// 第 3 次 200ms、第 4 次 300ms、第 5 次及以后都等 500ms。
// 正常情况结果经 Pub/Sub 送达，轮询只为 Pub/Sub 丢消息（如连接重连窗口）兜底：
// 前几次间隔短，快任务丢消息时也能很快补到结果；之后拉长到 500ms，慢任务不过度压 Redis。
var fallbackPollDelays = []time.Duration{
	50 * time.Millisecond,
	100 * time.Millisecond,
	200 * time.Millisecond,
	300 * time.Millisecond,
	500 * time.Millisecond,
}

// fallbackPollDelay 第 attempt 次（从 0 开始）兜底轮询前的等待时间，超出阶梯后固定取最后一档
func fallbackPollDelay(attempt int) time.Duration {
	if attempt < len(fallbackPollDelays) {
		return fallbackPollDelays[attempt]
	}
	return fallbackPollDelays[len(fallbackPollDelays)-1]
}

// AsynqMessageQueue 基于 asynq（Redis 后端）实现的消息队列
type AsynqMessageQueue struct {
	Namespace    string
	Timeout      time.Duration
	ServerConfig *asynq.Config // 消费端配置
	PollInterval time.Duration // 结果兜底轮询间隔，<=0 时按 pollInterval() 自动计算

	redisOpt         *asynq.RedisClientOpt
	redisClient      *redis.Client    // 用于 Pub/Sub 实时推送结果（跨进程/分布式可用）
	inspector        *asynq.Inspector // 共享，避免每次 Request 新建 Redis 连接池
	pushClient       *asynq.Client
	subServer        *asynq.Server
	serverStarted    bool
	startTimer       *time.Timer // 兜底延迟启动 timer：未在 Subscribe 后显式 Start 时触发
	mainMux          *asynq.ServeMux
	subscribedTopics cmap.ConcurrentMap[string, bool]
	pushTypeTopics   cmap.ConcurrentMap[string, reflect.Type]
	topicMu          sync.Mutex
	hubMu            sync.Mutex // 保护 hub，避免持 mu 做大延迟的网络 IO
	hub              *resultHub
	mu               sync.RWMutex
	closed           bool
}

// resultPrefix 结果 channel 的公共前缀：mq:result:{namespace}:
func (b *AsynqMessageQueue) resultPrefix() string {
	return fmt.Sprintf("mq:result:%s:", b.Namespace)
}

// resultChannel 返回某个任务结果推送的 Redis channel 名
func (b *AsynqMessageQueue) resultChannel(taskID string) string {
	return b.resultPrefix() + taskID
}

// resultPattern 结果 channel 的订阅模式（供共享 hub 使用 PSubscribe）
func (b *AsynqMessageQueue) resultPattern() string {
	return b.resultPrefix() + "*"
}

// taskIDOf 从结果 channel 名反解出 taskID
func (b *AsynqMessageQueue) taskIDOf(channel string) string {
	return strings.TrimPrefix(channel, b.resultPrefix())
}

// NewAsynqMessageQueue 创建新的 AsynqMessageQueue 实例
func NewAsynqMessageQueue(cfg *conn.Connect, mqConf *AsynqMessageQueue) (*AsynqMessageQueue, error) {
	if cfg == nil || cfg.Host == "" || cfg.Port == "" {
		return nil, fmt.Errorf("redis config error")
	}
	db := 0
	defaultWorkerNum := 30
	defaultNamespace := "default"
	defaultTimeout := time.Second * 5
	if cfg.Database != "" {
		dbTemp, err := conv.Convert[int](cfg.Database)
		if err == nil {
			db = dbTemp
		}
	}
	redisOpt := asynq.RedisClientOpt{
		Addr:     net.JoinHostPort(cfg.Host, cfg.Port),
		Username: cfg.Username,
		Password: cfg.Password,
		DB:       db,
	}
	client := asynq.NewClient(redisOpt)
	if mqConf == nil {
		mqConf = &AsynqMessageQueue{}
	}
	mqConf.pushClient = client
	mqConf.redisOpt = &redisOpt
	// Pub/Sub 需要独立的连接（subscribe 会占用连接，不能与命令复用同一连接池的常见模式冲突）
	mqConf.redisClient = redis.NewClient(&redis.Options{
		Addr:     net.JoinHostPort(cfg.Host, cfg.Port),
		Username: cfg.Username,
		Password: cfg.Password,
		DB:       db,
	})
	if mqConf.Timeout <= 0 {
		mqConf.Timeout = defaultTimeout
	}
	if mqConf.Namespace == "" {
		mqConf.Namespace = defaultNamespace
	}
	if mqConf.ServerConfig == nil {
		mqConf.ServerConfig = &asynq.Config{
			Concurrency:       defaultWorkerNum,
			Queues:            map[string]int{},
			TaskCheckInterval: defaultTaskCheckInterval,
		}
	}

	if mqConf.ServerConfig.Queues == nil {
		mqConf.ServerConfig.Queues = make(map[string]int)
	}

	mqConf.pushTypeTopics = cmap.New[reflect.Type]()
	mqConf.subscribedTopics = cmap.New[bool]()
	mqConf.mainMux = asynq.NewServeMux()
	mqConf.inspector = asynq.NewInspector(redisOpt)

	return mqConf, client.Ping()
}

func (b *AsynqMessageQueue) getTopicKey(topic string) string {
	return fmt.Sprintf("%s:%s", b.Namespace, topic)
}

func (b *AsynqMessageQueue) handleTopic(topic string, handleTask func(context.Context, *asynq.Task) error) bool {
	b.topicMu.Lock()
	defer b.topicMu.Unlock()

	topicKey := b.getTopicKey(topic)

	if exists := b.subscribedTopics.Has(topicKey); exists {
		return false
	}

	b.subscribedTopics.Set(topicKey, true)

	b.mainMux.HandleFunc(topicKey, handleTask)

	return true
}

// Publish 实现 Publisher 接口
func (b *AsynqMessageQueue) Publish(ctx context.Context, event *Event) (id string, err error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return "", fmt.Errorf("bus is closed")
	}
	ev, err := BuildEvent(event)
	if err != nil {
		return "", err
	}
	evString := conv.String(ev)

	topicKey := b.getTopicKey(event.Topic)

	if oneType, ok := b.pushTypeTopics.Get(topicKey); ok {
		currType := reflect.TypeOf(ev.Payload)
		if currType.String() != oneType.String() {
			log.Printf("error: push type error %s: %s, not type: %s, %s, value: %v \n", topicKey, ev.Topic, oneType.String(), currType.String(), ev.Payload)
		}
	} else {
		b.pushTypeTopics.Set(topicKey, reflect.TypeOf(ev.Payload))
	}

	task := asynq.NewTask(topicKey, []byte(evString))
	info, err := b.pushClient.EnqueueContext(ctx, task,
		asynq.TaskID(event.Id),
		asynq.Queue(topicKey),
		asynq.Timeout(b.Timeout),
		asynq.Retention(b.Timeout),
	)
	if err != nil {
		return "", fmt.Errorf("enqueue task failed: %v", err)
	}
	return info.ID, nil
}

// Close 实现 Publisher 接口
func (b *AsynqMessageQueue) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return
	}

	b.closed = true
	// 先停结果订阅，唤醒所有等待中的 Request，避免它们继续占用资源
	b.stopResultHub()
	_ = b.pushClient.Close()
	if b.inspector != nil {
		_ = b.inspector.Close()
	}
	if b.redisClient != nil {
		_ = b.redisClient.Close()
	}
	if b.subServer != nil {
		b.subServer.Shutdown()
	}
	if b.startTimer != nil {
		b.startTimer.Stop()
		b.startTimer = nil
	}
}

// Subscribe 实现 Consumer 接口
// 仅注册 handler 与对应 topic 队列，不启动 server；server 需在所有 Subscribe 调用完成后由 Start() 启动。
func (b *AsynqMessageQueue) Subscribe(topic string, handler ConsumerHandler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return fmt.Errorf("bus is closed")
	}
	topicKey := b.getTopicKey(topic)
	// 每个 topic 独立队列：任务只会出现在「注册了该 topic 的 worker」所监听的队列中，
	// 从根本上避免「共享命名空间队列时，未注册 topic 的任务被其它 worker 抢到 → handler not found」的间歇故障。
	// 语义：注册了同一 topic 的多个 worker 共同消费该队列（asynq 原子出队，谁先抢到谁消费）；
	//       没注册该 topic 的 worker 根本不监听该队列，因此永远抢不到。
	if _, ok := b.ServerConfig.Queues[topicKey]; !ok {
		b.ServerConfig.Queues[topicKey] = 1
	}
	// 兜底：若调用方未在全部 Subscribe 完成后显式调用 Start()（例如单测、单 topic 场景），
	// 则在短暂延迟后自动启动 server，此时所有同步注册的 topic 队列均已就绪。
	// 注意：RegisterActivities 会在循环结束后显式调用 Start()，会立即启动并取消此 timer。
	// asynq.Server 在 NewServer 时拷贝了队列配置，运行中新增的 topic 队列不会自动生效，
	// 因此这里统一用 timer 防抖后（重新）启动，兼容「先 Start 再动态 Subscribe」的场景。
	b.scheduleStart()
	isNew := b.handleTopic(topic, func(ctx context.Context, task *asynq.Task) error {
		// 格式错误，直接返回nil，不用重试
		// 用局部变量：handler 会被多个 worker goroutine 并发执行，写外层捕获的 topicKey 会产生数据竞争
		handlerTopicKey := b.getTopicKey(topic)
		if task.Type() != handlerTopicKey {
			log.Printf("handler error for topic %s: %s, not type", handlerTopicKey, task.Type())
			return nil
		}
		ev, err := conv.Convert[*Event](task.Payload())
		if err != nil {
			log.Printf("handler error for topic %s: %s, not type, error: %v", topic, task.Type(), err)
			return nil
		}
		// 执行用户 handler
		result, handlerErr := handler(ctx, ev)

		resp := new(httputil.CommResponse)
		resp.Params = ev
		resp.Data = result
		if handlerErr != nil {
			resp.Code = http.StatusInternalServerError
			resp.Message = handlerErr.Error()
		}
		// 将执行结果写入 ResultWriter（Call 同步等待需要）
		respString := conv.String(resp)
		if rw := task.ResultWriter(); rw != nil {
			_, _ = rw.Write([]byte(respString))
		}
		// 通过 Redis Pub/Sub 实时推送结果，唤醒等待中的 Request（支持分布式）。
		// 即便 ResultWriter 不可用也要推送，否则调用方只能靠轮询兜底才能拿到结果。
		if b.redisClient != nil {
			if pubErr := b.redisClient.Publish(context.Background(), b.resultChannel(ev.Id), respString).Err(); pubErr != nil {
				log.Printf("publish result to redis pub/sub failed for task %s: %v", ev.Id, pubErr)
			}
		}
		// 业务错误不重试：用 asynq.SkipRetry 哨兵错误包装，避免 asynq 默认重试（MaxRetry=25）
		// 业务错误通常是确定性的，重试无意义，且会让 Call 调用方长时间阻塞
		if handlerErr != nil {
			//return fmt.Errorf("%w: %v", asynq.SkipRetry, handlerErr)
			log.Printf("%s: %v", asynq.SkipRetry.Error(), handlerErr)
			return nil
		}
		return nil
	})
	if !isNew {
		return fmt.Errorf("topic %s sub already start", topic)
	}
	return nil
}

// scheduleStart 防抖调度 server 的启动/重启（调用方需持有 b.mu）。
//
// asynq.Server 在 NewServer 时就把队列配置拷贝进了内部状态，之后往 ServerConfig.Queues
// 里加 key 对运行中的 server 无效。为了让「先 Start、后动态 Subscribe」也能消费新 topic，
// 这里用一个短延时 timer 合并连续多次 Subscribe，只重启一次。
func (b *AsynqMessageQueue) scheduleStart() {
	if b.startTimer != nil {
		b.startTimer.Stop()
	}
	b.startTimer = time.AfterFunc(startDelay, func() {
		b.mu.Lock()
		b.startTimer = nil
		b.mu.Unlock()
		if err := b.Start(); err != nil {
			log.Println("asynq auto-start server error:", err)
		}
	})
}

// Start 启动消费端 server，消费所有已通过 Subscribe 注册的 topic 队列。
// 必须在完成全部 Subscribe 调用之后调用一次；可重复调用（会用当前队列集合重建 server，
// 以支持注册完成后再动态新增 topic 的场景）。
func (b *AsynqMessageQueue) Start() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.startTimer != nil {
		b.startTimer.Stop()
		b.startTimer = nil
	}
	if b.closed {
		return fmt.Errorf("bus is closed")
	}
	if len(b.ServerConfig.Queues) == 0 {
		return fmt.Errorf("no queue subscribed, call Subscribe before Start")
	}
	if b.subServer != nil {
		b.subServer.Shutdown()
	}
	b.subServer = asynq.NewServer(b.redisOpt, *b.ServerConfig)
	b.serverStarted = true
	goroutines.GoAsync(func(params ...any) {
		if err := b.subServer.Start(b.mainMux); err != nil {
			log.Println("start asynq server error:", err)
		}
	})
	return nil
}

// resultHub 整个实例复用一条 Pub/Sub 连接，按 taskID 在本地分发结果。
// 避免「每次 Request 都新建一条独占连接」导致：连接数随并发线性增长、goroutine 泄漏、
// 以及依赖调用方 Close 才能回收的生命周期问题。
type resultHub struct {
	mu     sync.Mutex
	subs   map[string]chan string // taskID -> 结果通道（缓冲 1，一次性投递）
	ps     *redis.PubSub
	closed bool
}

// startResultHub 懒启动共享订阅（幂等）。失败时不影响调用方，退化为纯轮询兜底。
func (b *AsynqMessageQueue) startResultHub() error {
	b.mu.RLock()
	closed := b.closed
	redisClient := b.redisClient
	b.mu.RUnlock()
	if closed {
		return fmt.Errorf("bus is closed")
	}
	if redisClient == nil {
		return fmt.Errorf("redis client is nil")
	}

	b.hubMu.Lock()
	defer b.hubMu.Unlock()
	if b.hub != nil {
		return nil
	}
	ps := redisClient.PSubscribe(context.Background(), b.resultPattern())
	// Ping 确认订阅已在服务端生效，避免首个结果在订阅生效前被发布而丢失
	if err := ps.Ping(context.Background()); err != nil {
		_ = ps.Close()
		return err
	}
	hub := &resultHub{subs: make(map[string]chan string), ps: ps}
	b.hub = hub
	go hub.dispatch(ps.Channel(), b.taskIDOf)
	return nil
}

// Warmup 预热同步调用（Request）所需的连接，可重复调用：
//   - 启动共享结果订阅（已启动则跳过），避免首次 Request 现场建立 Pub/Sub 连接；
//   - Ping 一次投递连接，让连接池保有可用连接，也可定时调用用于保活，避免空闲连接被回收后首次调用重新建连。
//
// 跨地域访问 Redis 时每次往返可达数百毫秒，进程启动后首次 Request 现场建连会多出数秒，
// 调用方可在启动或配置变更后异步调用本方法，把建连开销挪到业务调用之前。
func (b *AsynqMessageQueue) Warmup(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.RLock()
	closed := b.closed
	pushClient := b.pushClient
	b.mu.RUnlock()
	if closed {
		return fmt.Errorf("bus is closed")
	}
	if err := b.startResultHub(); err != nil {
		return fmt.Errorf("warmup result hub: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if pushClient == nil {
		return fmt.Errorf("push client is nil")
	}
	if err := pushClient.Ping(); err != nil {
		return fmt.Errorf("warmup ping redis: %w", err)
	}
	return nil
}

// stopResultHub 关闭共享订阅并唤醒所有仍在等待的调用方
func (b *AsynqMessageQueue) stopResultHub() {
	b.hubMu.Lock()
	hub := b.hub
	b.hub = nil
	b.hubMu.Unlock()
	if hub == nil {
		return
	}
	hub.mu.Lock()
	hub.closed = true
	hub.mu.Unlock()
	// Close 会关闭 msgCh，dispatch 退出并 close 掉所有等待中的通道
	_ = hub.ps.Close()
}

// dispatch 收到消息后按 taskID 投递；无人等待则丢弃（该结果仍会被轮询兜底拿到）
func (h *resultHub) dispatch(msgCh <-chan *redis.Message, taskIDOf func(string) string) {
	for msg := range msgCh {
		if msg == nil {
			continue
		}
		taskID := taskIDOf(msg.Channel)
		h.mu.Lock()
		ch, ok := h.subs[taskID]
		if ok {
			delete(h.subs, taskID) // 一次性：投递后即注销，防止重复投递
		}
		h.mu.Unlock()
		if !ok {
			continue // 无人等待（已超时返回），直接丢弃
		}
		select {
		case ch <- msg.Payload:
		default: // 缓冲 1 且非阻塞，绝不卡住分发协程
		}
	}
	// msgCh 已关闭（hub 被 Close）：唤醒所有仍在等待的调用方
	h.mu.Lock()
	for id, ch := range h.subs {
		close(ch)
		delete(h.subs, id)
	}
	h.mu.Unlock()
}

// subscribeResult 登记等待某个 taskID 的结果，返回的 unsub 必须由调用方 defer 执行
func (b *AsynqMessageQueue) subscribeResult(taskID string) (<-chan string, func()) {
	b.hubMu.Lock()
	hub := b.hub
	b.hubMu.Unlock()
	if hub == nil {
		return nil, func() {}
	}
	ch := make(chan string, 1)
	hub.mu.Lock()
	if hub.closed {
		hub.mu.Unlock()
		return nil, func() {}
	}
	hub.subs[taskID] = ch
	hub.mu.Unlock()
	return ch, func() {
		hub.mu.Lock()
		delete(hub.subs, taskID)
		hub.mu.Unlock()
	}
}

// Request 同步提交任务并等待 Consumer 处理完毕，实时返回执行结果
// 类似 HTTP 请求-响应模式，会阻塞直到任务完成或超时，返回 any
//
// 可靠性设计：
//  1. 先在共享 hub 登记订阅，再投递任务 —— Pub/Sub 只投递「订阅生效之后」发布的消息；
//  2. Pub/Sub 仅作低延迟快路径，不保证送达（订阅未生效、连接重连窗口内的消息都会丢），
//     因此主循环持续用 Inspector 周期轮询兜底，任何情况下都不会空等到超时；
//  3. 订阅只是本地 map 登记，不新建 Redis 连接，生命周期由 defer unsub 精确管理。
func (b *AsynqMessageQueue) Request(ctx context.Context, event *Event) (*httputil.CommResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if event == nil {
		return nil, fmt.Errorf("event is empty")
	}
	if event.Id == "" {
		event.Id = uuid.NewString()
	}
	taskID := event.Id

	// 1. 先登记结果订阅（复用共享连接），再投递任务
	if err := b.startResultHub(); err != nil {
		log.Printf("mq: result hub unavailable, fallback to polling only: %v", err)
	}
	resultCh, unsub := b.subscribeResult(taskID)
	defer unsub()

	// 2. 投递任务
	if _, err := b.Publish(ctx, event); err != nil {
		return nil, err
	}

	// 3. 等待结果。队列粒度是 topicKey（={namespace}:{topic}），轮询兜底必须按同一队列名查询
	return b.waitResult(ctx, taskID, b.getTopicKey(event.Topic), resultCh)
}

// taskCheckResult 一次后台兜底轮询的结果
type taskCheckResult struct {
	resp *httputil.CommResponse
	done bool
	err  error
}

// waitResult Pub/Sub 实时推送（快路径）+ Inspector 后台轮询（正确性兜底）
// queueName 为任务所在队列名（topicKey）；inspector.GetTaskInfo 是单队列查找，传错队列会导致兜底静默失效
//
// 结果订阅在投递任务前已登记并经 Ping 确认生效，正常情况下结果一定经 Pub/Sub 送达，
// 因此有订阅时不再一开始就同步查 GetTaskInfo（每次 2 次 Redis 往返，跨地域时约占单次调用的 2/3 耗时），
// 而是按 fallbackPollDelays 阶梯式等待后兜底轮询；轮询放到后台 goroutine，不阻塞 Pub/Sub 结果的接收。
// 订阅不可用（resultCh 为 nil 或已关闭）时立即开始轮询，之后按 pollInterval 周期查。
func (b *AsynqMessageQueue) waitResult(ctx context.Context, taskID, queueName string, resultCh <-chan string) (*httputil.CommResponse, error) {
	inspector := b.getInspector()

	deadline := time.Now().Add(b.Timeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	interval := b.pollInterval()
	pollAttempt := 0 // 有订阅时已进行的兜底轮询次数，决定下一次的阶梯等待
	nextPollDelay := func() time.Duration {
		if resultCh == nil {
			return interval
		}
		d := fallbackPollDelay(pollAttempt)
		pollAttempt++
		return d
	}
	firstPollDelay := time.Duration(0)
	if resultCh != nil {
		firstPollDelay = nextPollDelay()
	}
	pollTimer := time.NewTimer(firstPollDelay)
	defer pollTimer.Stop()

	// 缓冲 1：同一时刻最多一个后台查询，调用方提前返回时 goroutine 也能写入后退出，不会泄漏
	checkCh := make(chan taskCheckResult, 1)
	checking := false

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, fmt.Errorf("call: wait result timeout for task %s, timeout: %s", taskID, b.Timeout)
		case payload, ok := <-resultCh: // resultCh 为 nil 时该 case 永久阻塞，不影响其余分支
			if !ok {
				resultCh = nil // hub 已关闭，退化为纯轮询，立即查一次
				if !checking {
					resetTimer(pollTimer, 0)
				}
				continue
			}
			resp := &httputil.CommResponse{}
			if len(payload) > 0 {
				_ = conv.Unmarshal([]byte(payload), resp)
			}
			if resp.Message != "" {
				return resp, fmt.Errorf("%s", resp.Message)
			}
			return resp, nil
		case <-pollTimer.C:
			if inspector == nil {
				continue
			}
			checking = true
			go func() {
				resp, done, err := b.checkTaskResult(inspector, queueName, taskID)
				checkCh <- taskCheckResult{resp: resp, done: done, err: err}
			}()
		case r := <-checkCh:
			checking = false
			if r.done {
				return r.resp, r.err
			}
			pollTimer.Reset(nextPollDelay())
		}
	}
}

// resetTimer 安全重置 timer：先停止并排空可能残留的触发信号，再按新时长启动
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// pollInterval 兜底轮询间隔：快任务能很快补到结果，慢任务不过度压 Redis
func (b *AsynqMessageQueue) pollInterval() time.Duration {
	if b.PollInterval > 0 {
		return b.PollInterval
	}
	interval := b.Timeout / 50
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	if interval > 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	return interval
}

// getInspector 共享 Inspector，避免每次 Request 新建 Redis 连接池
func (b *AsynqMessageQueue) getInspector() *asynq.Inspector {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inspector == nil && b.redisOpt != nil {
		b.inspector = asynq.NewInspector(*b.redisOpt)
	}
	return b.inspector
}

// checkTaskResult 用 Inspector 查一次任务结果，done=true 表示已终态可返回
func (b *AsynqMessageQueue) checkTaskResult(inspector *asynq.Inspector, queueName, taskID string) (*httputil.CommResponse, bool, error) {
	// 注意：GetTaskInfo 是单队列查找，queueName 必须与 Publish 时的 asynq.Queue 一致（即 topicKey），
	// 否则恒返回 not found，轮询兜底会静默失效
	taskInfo, err := inspector.GetTaskInfo(queueName, taskID)
	if err != nil {
		// 任务尚未落库（仍在队列中未开始处理），属于正常情况，继续等待 Pub/Sub
		return nil, false, nil
	}
	switch taskInfo.State {
	case asynq.TaskStateCompleted:
		resp := &httputil.CommResponse{}
		if len(taskInfo.Result) > 0 {
			_ = conv.Unmarshal(taskInfo.Result, resp)
		}
		if resp.Message != "" {
			return resp, true, fmt.Errorf("%s", resp.Message)
		}
		return resp, true, nil
	case asynq.TaskStateRetry:
		resp := &httputil.CommResponse{}
		if len(taskInfo.Result) > 0 {
			_ = conv.Unmarshal(taskInfo.Result, resp)
		}
		if resp.Message != "" {
			return resp, true, fmt.Errorf("%s", resp.Message)
		}
		return nil, true, fmt.Errorf("task retry: %s", taskInfo.LastErr)
	case asynq.TaskStateArchived:
		return nil, true, fmt.Errorf("task archived: %s", string(taskInfo.Result))
	default:
		// 其他状态（active/pending/scheduled）继续等待 Pub/Sub 推送
		return nil, false, nil
	}
}
