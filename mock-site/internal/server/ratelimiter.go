package server

import (
	"sync"
	"time"
)

// domainRateLimiter 是按 key(domain/host) 分桶的令牌桶限速器。
//
// 尺度对齐 Flink 反馈判定:实验用 Base QPS=6、服务端 rps=1.5 时,
// Transport ×1.0 和 ×0.5 都会稳定产生超过 20% 的 429；连续坏窗口后
// Transport ×0.1 令 effective_qps 降到 0.6,低于服务端 rps,429 消失,domain
// 回到 healthy,倍率回升——形成可观测的闭环自我震荡,证明反馈链在起作用。
type domainRateLimiter struct {
	rps   float64
	burst float64
	mu    sync.Mutex
	// buckets 保存每个 key 当前令牌数和上次补充时间。
	buckets map[string]*tokenBucket
	now     func() time.Time
}

type tokenBucket struct {
	tokens   float64
	lastFill time.Time
}

func newDomainRateLimiter(rps float64, burst float64) *domainRateLimiter {
	return &domainRateLimiter{
		rps:     rps,
		burst:   burst,
		buckets: make(map[string]*tokenBucket),
		now:     time.Now,
	}
}

// allow 尝试为 key 取一个令牌。rps<=0 表示关闭限速,恒返回 true。
func (l *domainRateLimiter) allow(key string) bool {
	if l.rps <= 0 {
		return true
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	bucket, ok := l.buckets[key]
	if !ok {
		// 新 domain 初始装满,允许一段突发后再受稳态速率约束。
		bucket = &tokenBucket{tokens: l.burst, lastFill: now}
		l.buckets[key] = bucket
	} else {
		elapsed := now.Sub(bucket.lastFill).Seconds()
		if elapsed > 0 {
			bucket.tokens = minFloat(l.burst, bucket.tokens+elapsed*l.rps)
			bucket.lastFill = now
		}
	}

	if bucket.tokens < 1 {
		return false
	}
	bucket.tokens--
	return true
}

func minFloat(a float64, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
