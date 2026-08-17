package components

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	StatusHealthy      = "healthy"
	StatusUnhealthy    = "unhealthy"
	StatusUnreachable  = "unreachable"
	StatusUnconfigured = "unconfigured"
)

// Config 保存控制台需要主动探测的组件地址。
type Config struct {
	VectorHealthURL      string
	VectorECS2HealthURL  string
	VectorECS3HealthURL  string
	RedisAddress         string
	RedisPassword        string
	KafkaAddress         string
	MinIOHealthURL       string
	FlinkHealthURL       string
	CleanerHealthURL     string
	IdentityHealthURL    string
	FrontierHealthURL    string
	PolicyHealthURL      string
	PolicyMySQLAddress   string
	IdentityMySQLAddress string
	Timeout              time.Duration
}

// Component 描述一个组件最近一次主动健康检查结果。
type Component struct {
	Name      string `json:"name"`
	Kind      string `json:"kind"`
	Location  string `json:"location"`
	Status    string `json:"status"`
	Target    string `json:"target"`
	LatencyMS int64  `json:"latency_ms"`
	Detail    string `json:"detail"`
	CheckedAt string `json:"checked_at"`
}

type probeSpec struct {
	name     string
	kind     string
	location string
	target   string
	run      func(context.Context, string) (string, error)
}

// Prober 并发执行轻量主动探针，避免单个云端超时阻塞整个页面。
type Prober struct {
	timeout       time.Duration
	redisPassword string
	httpClient    *http.Client
	specs         []probeSpec
}

func New(cfg Config) *Prober {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	prober := &Prober{
		timeout:       timeout,
		redisPassword: cfg.RedisPassword,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
	prober.specs = []probeSpec{
		{name: "Vector", kind: "collector", location: "local", target: cfg.VectorHealthURL, run: prober.probeHTTP},
		{name: "Vector Agent ECS2", kind: "collector", location: "cloud-ecs2", target: cfg.VectorECS2HealthURL, run: prober.probeHTTP},
		{name: "Vector Agent ECS3", kind: "collector", location: "cloud-ecs3", target: cfg.VectorECS3HealthURL, run: prober.probeHTTP},
		{name: "Redis", kind: "state", location: "cloud-ecs1", target: cfg.RedisAddress, run: prober.probeRedis},
		{name: "Redpanda / Kafka", kind: "message-queue", location: "cloud-ecs1", target: cfg.KafkaAddress, run: prober.probeKafka},
		{name: "Frontier", kind: "scheduler", location: "cloud-ecs1", target: cfg.FrontierHealthURL, run: prober.probeHTTP},
		{name: "Policy Controller", kind: "control-plane", location: "cloud-ecs1", target: cfg.PolicyHealthURL, run: prober.probeHTTP},
		{name: "Policy MySQL", kind: "state", location: "cloud-ecs1", target: cfg.PolicyMySQLAddress, run: prober.probeMySQL},
		{name: "MinIO", kind: "object-storage", location: "cloud-ecs2", target: cfg.MinIOHealthURL, run: prober.probeHTTP},
		{name: "Flink Stream", kind: "stream-processing", location: "cloud-ecs2", target: cfg.FlinkHealthURL, run: prober.probeHTTP},
		{name: "Cleaner Service", kind: "training-data", location: "cloud-ecs2", target: cfg.CleanerHealthURL, run: prober.probeHTTP},
		{name: "Identity API", kind: "identity", location: "cloud-ecs2", target: cfg.IdentityHealthURL, run: prober.probeHTTP},
		{name: "Identity MySQL", kind: "state", location: "cloud-ecs2", target: cfg.IdentityMySQLAddress, run: prober.probeMySQL},
	}
	return prober
}

func (p *Prober) ProbeAll(ctx context.Context) []Component {
	results := make([]Component, len(p.specs))
	var waitGroup sync.WaitGroup
	for index, spec := range p.specs {
		waitGroup.Add(1)
		go func(index int, spec probeSpec) {
			defer waitGroup.Done()
			results[index] = p.probe(ctx, spec)
		}(index, spec)
	}
	waitGroup.Wait()
	return results
}

func (p *Prober) probe(ctx context.Context, spec probeSpec) Component {
	result := Component{
		Name:      spec.name,
		Kind:      spec.kind,
		Location:  spec.location,
		Status:    StatusUnconfigured,
		Target:    spec.target,
		CheckedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if strings.TrimSpace(spec.target) == "" {
		result.Detail = "health target is not configured"
		return result
	}

	startedAt := time.Now()
	probeContext, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	detail, err := spec.run(probeContext, spec.target)
	result.LatencyMS = time.Since(startedAt).Milliseconds()
	if err != nil {
		result.Status = classifyError(err)
		result.Detail = err.Error()
		return result
	}
	result.Status = StatusHealthy
	result.Detail = detail
	return result
}

func (p *Prober) probeHTTP(ctx context.Context, target string) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return "", err
	}
	response, err := p.httpClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(response.Body, 256))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	detail := strings.TrimSpace(string(body))
	if detail == "" {
		detail = response.Status
	}
	return detail, nil
}

func (p *Prober) probeKafka(ctx context.Context, target string) (string, error) {
	connection, err := (&net.Dialer{Timeout: p.timeout}).DialContext(ctx, "tcp", target)
	if err != nil {
		return "", err
	}
	defer connection.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}

	const correlationID int32 = 1
	const clientID = "webone-dashboard"
	// Kafka ApiVersions v0：request header 后无 body，足以验证 broker 协议而非只测 TCP 端口。
	requestLength := 2 + 2 + 4 + 2 + len(clientID)
	request := make([]byte, 4+requestLength)
	binary.BigEndian.PutUint32(request[0:4], uint32(requestLength))
	binary.BigEndian.PutUint16(request[4:6], 18)
	binary.BigEndian.PutUint16(request[6:8], 0)
	binary.BigEndian.PutUint32(request[8:12], uint32(correlationID))
	binary.BigEndian.PutUint16(request[12:14], uint16(len(clientID)))
	copy(request[14:], clientID)
	if _, err := connection.Write(request); err != nil {
		return "", err
	}

	var responseSizeBuffer [4]byte
	if _, err := io.ReadFull(connection, responseSizeBuffer[:]); err != nil {
		return "", err
	}
	responseSize := binary.BigEndian.Uint32(responseSizeBuffer[:])
	if responseSize < 6 || responseSize > 4*1024*1024 {
		return "", fmt.Errorf("unexpected Kafka response size: %d", responseSize)
	}
	response := make([]byte, responseSize)
	if _, err := io.ReadFull(connection, response); err != nil {
		return "", err
	}
	if int32(binary.BigEndian.Uint32(response[0:4])) != correlationID {
		return "", fmt.Errorf("unexpected Kafka correlation id")
	}
	if errorCode := int16(binary.BigEndian.Uint16(response[4:6])); errorCode != 0 {
		return "", fmt.Errorf("Kafka ApiVersions error code: %d", errorCode)
	}
	return "Kafka ApiVersions succeeded", nil
}

func (p *Prober) probeMySQL(ctx context.Context, target string) (string, error) {
	connection, err := (&net.Dialer{Timeout: p.timeout}).DialContext(ctx, "tcp", target)
	if err != nil {
		return "", err
	}
	defer connection.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}

	// MySQL 连接后由 server 先发 Initial Handshake Packet。读到它即证明 mysqld 在协议层响应,
	// 而不只是 TCP 端口开着(比如被 LB 接管或进程 hang 住)。
	// 包结构: 3 字节 payload 长度(小端) + 1 字节 sequence id + payload。
	var header [4]byte
	if _, err := io.ReadFull(connection, header[:]); err != nil {
		return "", err
	}
	payloadLength := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	if payloadLength <= 0 || payloadLength > 1024 {
		return "", fmt.Errorf("unexpected MySQL handshake length: %d", payloadLength)
	}
	payload := make([]byte, payloadLength)
	if _, err := io.ReadFull(connection, payload); err != nil {
		return "", err
	}

	// payload[0] 是 protocol version。10 = 现代握手协议;0xff 表示 server 直接返回 ERR 包(如连接数超限)。
	protocolVersion := payload[0]
	if protocolVersion == 0xff {
		return "", fmt.Errorf("MySQL returned error packet during handshake")
	}
	if protocolVersion != 10 {
		return "", fmt.Errorf("unexpected MySQL protocol version: %d", protocolVersion)
	}
	// protocol version 之后是以 NUL 结尾的 server version 字符串。
	end := bytes.IndexByte(payload[1:], 0)
	if end < 0 {
		return "", fmt.Errorf("malformed MySQL handshake: missing server version terminator")
	}
	serverVersion := string(payload[1 : 1+end])
	return fmt.Sprintf("MySQL handshake ok (server %s)", serverVersion), nil
}

func (p *Prober) probeRedis(ctx context.Context, target string) (string, error) {
	connection, err := (&net.Dialer{Timeout: p.timeout}).DialContext(ctx, "tcp", target)
	if err != nil {
		return "", err
	}
	defer connection.Close()
	deadline, ok := ctx.Deadline()
	if ok {
		_ = connection.SetDeadline(deadline)
	}
	if strings.TrimSpace(p.redisPassword) != "" {
		if _, err := io.WriteString(connection, redisCommand("AUTH", p.redisPassword)); err != nil {
			return "", err
		}
		reply, err := bufio.NewReader(connection).ReadString('\n')
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(reply) != "+OK" {
			return "", fmt.Errorf("unexpected Redis AUTH response: %q", strings.TrimSpace(reply))
		}
	}
	if _, err := io.WriteString(connection, "*1\r\n$4\r\nPING\r\n"); err != nil {
		return "", err
	}
	reply, err := bufio.NewReader(connection).ReadString('\n')
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(reply) != "+PONG" {
		return "", fmt.Errorf("unexpected Redis PING response: %q", strings.TrimSpace(reply))
	}
	return "PING PONG", nil
}

func redisCommand(command string, args ...string) string {
	parts := append([]string{command}, args...)
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("*%d\r\n", len(parts)))
	for _, part := range parts {
		builder.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(part), part))
	}
	return builder.String()
}

func classifyError(err error) string {
	if err == nil {
		return StatusHealthy
	}
	if isNetworkError(err) {
		return StatusUnreachable
	}
	return StatusUnhealthy
}

func isNetworkError(err error) bool {
	if err == nil {
		return false
	}
	if netError, ok := err.(net.Error); ok {
		return netError.Timeout() || !netError.Temporary()
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "connection refused") ||
		strings.Contains(message, "no such host") ||
		strings.Contains(message, "network is unreachable")
}
