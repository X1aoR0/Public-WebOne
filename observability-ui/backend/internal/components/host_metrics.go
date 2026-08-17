package components

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	HostStatusSampling = "sampling"
	HostStatusWarning  = "warning"
	HostStatusCritical = "critical"
)

// HostMetricsConfig 保存各 ECS 的 Vector Prometheus exporter 地址。
type HostMetricsConfig struct {
	ECS1URL string
	ECS2URL string
	ECS3URL string
	Timeout time.Duration
}

// HostMetrics 是 Services 页面展示的单台 ECS 实时资源快照。
type HostMetrics struct {
	Name              string     `json:"name"`
	Location          string     `json:"location"`
	Status            string     `json:"status"`
	Target            string     `json:"target"`
	CPUUsagePercent   *float64   `json:"cpu_usage_percent"`
	CPUCores          int        `json:"cpu_cores"`
	MemoryUsedBytes   float64    `json:"memory_used_bytes"`
	MemoryTotalBytes  float64    `json:"memory_total_bytes"`
	MemoryUsedPercent float64    `json:"memory_used_percent"`
	Disks             []HostDisk `json:"disks"`
	Load1             float64    `json:"load_1"`
	Load5             float64    `json:"load_5"`
	Load15            float64    `json:"load_15"`
	UptimeSeconds     float64    `json:"uptime_seconds"`
	LatencyMS         int64      `json:"latency_ms"`
	Detail            string     `json:"detail"`
	CheckedAt         string     `json:"checked_at"`
}

// HostDisk 区分系统盘和数据盘，并保留未挂载块设备状态。
type HostDisk struct {
	Role        string  `json:"role"`
	Device      string  `json:"device"`
	Mountpoint  string  `json:"mountpoint"`
	Mounted     bool    `json:"mounted"`
	UsedBytes   float64 `json:"used_bytes"`
	TotalBytes  float64 `json:"total_bytes"`
	UsedPercent float64 `json:"used_percent"`
	Status      string  `json:"status"`
	Detail      string  `json:"detail"`
}

type cpuSnapshot struct {
	total float64
	idle  float64
}

type hostSpec struct {
	name     string
	location string
	target   string
}

// HostMetricsCollector 拉取 Vector host_metrics，并用相邻两次 CPU counter 计算使用率。
type HostMetricsCollector struct {
	timeout    time.Duration
	httpClient *http.Client
	specs      []hostSpec
	mu         sync.Mutex
	cpuHistory map[string]cpuSnapshot
}

func NewHostMetricsCollector(cfg HostMetricsConfig) *HostMetricsCollector {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &HostMetricsCollector{
		timeout: timeout,
		httpClient: &http.Client{
			Timeout: timeout,
		},
		specs: []hostSpec{
			{name: "ECS1", location: "cloud-ecs1", target: cfg.ECS1URL},
			{name: "ECS2", location: "cloud-ecs2", target: cfg.ECS2URL},
			{name: "ECS3", location: "cloud-ecs3", target: cfg.ECS3URL},
		},
		cpuHistory: make(map[string]cpuSnapshot),
	}
}

func (c *HostMetricsCollector) CollectAll(ctx context.Context) []HostMetrics {
	results := make([]HostMetrics, len(c.specs))
	var waitGroup sync.WaitGroup
	for index, spec := range c.specs {
		waitGroup.Add(1)
		go func(index int, spec hostSpec) {
			defer waitGroup.Done()
			results[index] = c.collect(ctx, spec)
		}(index, spec)
	}
	waitGroup.Wait()
	return results
}

func (c *HostMetricsCollector) collect(ctx context.Context, spec hostSpec) HostMetrics {
	result := HostMetrics{
		Name:      spec.name,
		Location:  spec.location,
		Status:    StatusUnconfigured,
		Target:    spec.target,
		CheckedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if strings.TrimSpace(spec.target) == "" {
		result.Detail = "host metrics target is not configured"
		return result
	}

	startedAt := time.Now()
	probeContext, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	samples, err := c.fetch(probeContext, spec.target)
	result.LatencyMS = time.Since(startedAt).Milliseconds()
	if err != nil {
		result.Status = classifyError(err)
		result.Detail = err.Error()
		return result
	}

	populateHostMetrics(&result, samples)
	result.CPUUsagePercent = c.cpuUsage(spec.name, samples)
	result.Status, result.Detail = classifyHostMetrics(result)
	return result
}

func (c *HostMetricsCollector) fetch(ctx context.Context, target string) ([]prometheusSample, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 256))
		return nil, fmt.Errorf("HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	return parsePrometheus(response.Body)
}

func (c *HostMetricsCollector) cpuUsage(name string, samples []prometheusSample) *float64 {
	current := cpuCounters(samples)
	if current.total <= 0 {
		return nil
	}

	c.mu.Lock()
	previous, exists := c.cpuHistory[name]
	c.cpuHistory[name] = current
	c.mu.Unlock()
	if !exists {
		return nil
	}
	totalDelta := current.total - previous.total
	idleDelta := current.idle - previous.idle
	if totalDelta <= 0 || idleDelta < 0 {
		return nil
	}
	usage := clampPercent((1 - idleDelta/totalDelta) * 100)
	return &usage
}

func populateHostMetrics(result *HostMetrics, samples []prometheusSample) {
	result.CPUCores = countLabelValues(samples, "host_cpu_seconds_total", "cpu")
	result.MemoryTotalBytes = metricValue(samples, "host_memory_total_bytes", nil)
	available := metricValue(samples, "host_memory_available_bytes", nil)
	if result.MemoryTotalBytes > 0 {
		result.MemoryUsedBytes = math.Max(0, result.MemoryTotalBytes-available)
		result.MemoryUsedPercent = clampPercent(result.MemoryUsedBytes / result.MemoryTotalBytes * 100)
	}

	result.Disks = hostDisks(samples)
	result.Load1 = metricValue(samples, "host_load1", nil)
	result.Load5 = metricValue(samples, "host_load5", nil)
	result.Load15 = metricValue(samples, "host_load15", nil)
	result.UptimeSeconds = metricValue(samples, "host_uptime", nil)
}

func classifyHostMetrics(metrics HostMetrics) (string, string) {
	if metrics.MemoryTotalBytes <= 0 || len(metrics.Disks) == 0 || metrics.CPUCores <= 0 {
		return StatusUnhealthy, "required host metrics are missing"
	}
	cpu := 0.0
	if metrics.CPUUsagePercent != nil {
		cpu = *metrics.CPUUsagePercent
	}
	maxUsage := math.Max(cpu, metrics.MemoryUsedPercent)
	for _, disk := range metrics.Disks {
		if disk.Mounted {
			maxUsage = math.Max(maxUsage, disk.UsedPercent)
		}
	}
	if maxUsage >= 95 {
		return HostStatusCritical, "resource usage is at or above 95%"
	}
	if maxUsage >= 85 {
		return HostStatusWarning, "resource usage is at or above 85%"
	}
	if metrics.CPUUsagePercent == nil {
		return HostStatusSampling, "waiting for the second CPU counter sample"
	}
	return StatusHealthy, "host metrics are within thresholds"
}

type prometheusSample struct {
	name   string
	labels map[string]string
	value  float64
}

func parsePrometheus(reader io.Reader) ([]prometheusSample, error) {
	scanner := bufio.NewScanner(io.LimitReader(reader, 4*1024*1024))
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	var samples []prometheusSample
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		name, labels, err := parseMetricIdentifier(fields[0])
		if err != nil {
			continue
		}
		samples = append(samples, prometheusSample{name: name, labels: labels, value: value})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(samples) == 0 {
		return nil, errors.New("no Prometheus samples found")
	}
	return samples, nil
}

func parseMetricIdentifier(raw string) (string, map[string]string, error) {
	open := strings.IndexByte(raw, '{')
	if open < 0 {
		return raw, nil, nil
	}
	if !strings.HasSuffix(raw, "}") {
		return "", nil, errors.New("invalid metric labels")
	}
	name := raw[:open]
	labels := make(map[string]string)
	labelText := raw[open+1 : len(raw)-1]
	for _, pair := range splitLabels(labelText) {
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 {
			continue
		}
		value, err := strconv.Unquote(parts[1])
		if err != nil {
			continue
		}
		labels[parts[0]] = value
	}
	return name, labels, nil
}

func splitLabels(raw string) []string {
	var parts []string
	start := 0
	escaped := false
	inQuotes := false
	for index, char := range raw {
		switch {
		case escaped:
			escaped = false
		case char == '\\':
			escaped = true
		case char == '"':
			inQuotes = !inQuotes
		case char == ',' && !inQuotes:
			parts = append(parts, raw[start:index])
			start = index + 1
		}
	}
	if start <= len(raw) {
		parts = append(parts, raw[start:])
	}
	return parts
}

func cpuCounters(samples []prometheusSample) cpuSnapshot {
	var snapshot cpuSnapshot
	for _, sample := range samples {
		if sample.name != "host_cpu_seconds_total" {
			continue
		}
		snapshot.total += sample.value
		if sample.labels["mode"] == "idle" || sample.labels["mode"] == "io_wait" {
			snapshot.idle += sample.value
		}
	}
	return snapshot
}

func metricValue(samples []prometheusSample, name string, labels map[string]string) float64 {
	for _, sample := range samples {
		if sample.name == name && labelsMatch(sample.labels, labels) {
			return sample.value
		}
	}
	return 0
}

func labelsMatch(actual map[string]string, expected map[string]string) bool {
	for key, value := range expected {
		if actual[key] != value {
			return false
		}
	}
	return true
}

func countLabelValues(samples []prometheusSample, name string, label string) int {
	values := make(map[string]struct{})
	for _, sample := range samples {
		if sample.name == name && sample.labels[label] != "" {
			values[sample.labels[label]] = struct{}{}
		}
	}
	return len(values)
}

func hostDisks(samples []prometheusSample) []HostDisk {
	root := filesystemDisk(samples, "root", "/host/root")
	if root.TotalBytes <= 0 {
		root = largestFilesystemDisk(samples)
		root.Role = "root"
	}
	disks := []HostDisk{root}
	rootParent := parentBlockDevice(root.Device)

	data := filesystemDisk(samples, "data", "/host/data")
	if data.TotalBytes > 0 && parentBlockDevice(data.Device) != rootParent {
		disks = append(disks, data)
		return disks
	}

	for _, block := range blockDevices(samples) {
		if block.Device == rootParent {
			continue
		}
		disks = append(disks, HostDisk{
			Role:       "data",
			Device:     block.Device,
			Mountpoint: "",
			Mounted:    false,
			TotalBytes: block.TotalBytes,
			Status:     "unmounted",
			Detail:     "block device exists but has no filesystem mount",
		})
	}
	return disks
}

func filesystemDisk(samples []prometheusSample, role string, mountpoint string) HostDisk {
	labels := map[string]string{"mountpoint": mountpoint}
	total := metricValue(samples, "host_filesystem_total_bytes", labels)
	used := metricValue(samples, "host_filesystem_used_bytes", labels)
	device := metricLabel(samples, "host_filesystem_total_bytes", labels, "device")
	disk := HostDisk{
		Role:       role,
		Device:     device,
		Mountpoint: displayMountpoint(role, mountpoint),
		Mounted:    total > 0,
		UsedBytes:  used,
		TotalBytes: total,
		Status:     StatusHealthy,
		Detail:     "filesystem mounted",
	}
	if total > 0 {
		disk.UsedPercent = clampPercent(used / total * 100)
		disk.Status = diskUsageStatus(disk.UsedPercent)
	}
	return disk
}

func largestFilesystemDisk(samples []prometheusSample) HostDisk {
	var disk HostDisk
	for _, sample := range samples {
		if sample.name != "host_filesystem_total_bytes" || sample.value <= disk.TotalBytes {
			continue
		}
		labels := map[string]string{"mountpoint": sample.labels["mountpoint"]}
		disk = HostDisk{
			Device:     sample.labels["device"],
			Mountpoint: sample.labels["mountpoint"],
			Mounted:    true,
			UsedBytes:  metricValue(samples, "host_filesystem_used_bytes", labels),
			TotalBytes: sample.value,
			Status:     StatusHealthy,
			Detail:     "filesystem mounted",
		}
		disk.UsedPercent = clampPercent(disk.UsedBytes / disk.TotalBytes * 100)
		disk.Status = diskUsageStatus(disk.UsedPercent)
	}
	return disk
}

type blockDevice struct {
	Device     string
	TotalBytes float64
}

func blockDevices(samples []prometheusSample) []blockDevice {
	var devices []blockDevice
	for _, sample := range samples {
		if sample.name != "host_block_device_size_bytes" || sample.labels["device"] == "" || sample.value <= 0 {
			continue
		}
		devices = append(devices, blockDevice{Device: sample.labels["device"], TotalBytes: sample.value})
	}
	return devices
}

func metricLabel(samples []prometheusSample, name string, labels map[string]string, label string) string {
	for _, sample := range samples {
		if sample.name == name && labelsMatch(sample.labels, labels) {
			return sample.labels[label]
		}
	}
	return ""
}

func parentBlockDevice(device string) string {
	device = strings.TrimPrefix(device, "/dev/")
	if strings.HasPrefix(device, "nvme") || strings.HasPrefix(device, "mmcblk") {
		if index := strings.LastIndex(device, "p"); index > 0 {
			return device[:index]
		}
		return device
	}
	return strings.TrimRight(device, "0123456789")
}

func displayMountpoint(role string, mountpoint string) string {
	if role == "root" && mountpoint == "/host/root" {
		return "/"
	}
	if role == "data" && mountpoint == "/host/data" {
		return "/data"
	}
	return mountpoint
}

func diskUsageStatus(percent float64) string {
	if percent >= 95 {
		return HostStatusCritical
	}
	if percent >= 85 {
		return HostStatusWarning
	}
	return StatusHealthy
}

func clampPercent(value float64) float64 {
	return math.Max(0, math.Min(100, value))
}
