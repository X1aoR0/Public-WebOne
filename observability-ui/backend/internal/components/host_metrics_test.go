package components

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostMetricsCollectorCalculatesUsageAcrossSamples_BitsUT(t *testing.T) {
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		count := requestCount.Add(1)
		cpuUser := 20.0
		cpuIdle := 80.0
		if count > 3 {
			cpuUser = 30
			cpuIdle = 90
		}
		_, _ = fmt.Fprintf(w, hostMetricsFixture, cpuUser, cpuIdle)
	}))
	defer server.Close()

	collector := NewHostMetricsCollector(HostMetricsConfig{
		ECS1URL: server.URL,
		ECS2URL: server.URL,
		ECS3URL: server.URL,
		Timeout: time.Second,
	})
	first := collector.CollectAll(context.Background())
	if first[0].Status != HostStatusSampling || first[0].CPUUsagePercent != nil {
		t.Fatalf("first = %+v", first[0])
	}
	second := collector.CollectAll(context.Background())
	if second[0].Status != StatusHealthy || second[0].CPUUsagePercent == nil {
		t.Fatalf("second = %+v", second[0])
	}
	if *second[0].CPUUsagePercent < 49.9 || *second[0].CPUUsagePercent > 50.1 {
		t.Fatalf("cpu usage = %.2f", *second[0].CPUUsagePercent)
	}
	if second[0].MemoryUsedPercent != 50 || len(second[0].Disks) != 2 || second[0].Disks[0].UsedPercent != 25 {
		t.Fatalf("memory/disks = %.2f/%+v", second[0].MemoryUsedPercent, second[0].Disks)
	}
	if second[0].Disks[1].Role != "data" || second[0].Disks[1].Mounted || second[0].Disks[1].TotalBytes != 5000 {
		t.Fatalf("data disk = %+v", second[0].Disks[1])
	}
	if second[0].CPUCores != 1 || second[0].UptimeSeconds != 3600 {
		t.Fatalf("cores/uptime = %d/%.0f", second[0].CPUCores, second[0].UptimeSeconds)
	}
}

func TestHostMetricsCollectorClassifiesUnconfiguredAndCritical_BitsUT(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		body := fmt.Sprintf(hostMetricsFixture, 20.0, 80.0)
		body = strings.Replace(body, "host_memory_available_bytes 400", "host_memory_available_bytes 20", 1)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	collector := NewHostMetricsCollector(HostMetricsConfig{ECS1URL: server.URL})
	results := collector.CollectAll(context.Background())
	if results[0].Status != HostStatusCritical {
		t.Fatalf("ecs1 = %+v", results[0])
	}
	if results[1].Status != StatusUnconfigured {
		t.Fatalf("ecs2 = %+v", results[1])
	}
	if results[2].Status != StatusUnconfigured {
		t.Fatalf("ecs3 = %+v", results[2])
	}
}

func TestParseMetricIdentifierHandlesLabels_BitsUT(t *testing.T) {
	name, labels, err := parseMetricIdentifier(`host_cpu_seconds_total{cpu="0",mode="idle",host="ecs1"}`)
	if err != nil {
		t.Fatal(err)
	}
	if name != "host_cpu_seconds_total" || labels["cpu"] != "0" || labels["mode"] != "idle" {
		t.Fatalf("name=%q labels=%+v", name, labels)
	}
}

const hostMetricsFixture = `
host_cpu_seconds_total{cpu="0",mode="user"} %f
host_cpu_seconds_total{cpu="0",mode="idle"} %f
host_memory_total_bytes 800
host_memory_available_bytes 400
host_filesystem_total_bytes{device="/dev/vda3",mountpoint="/host/root"} 1000
host_filesystem_used_bytes{device="/dev/vda3",mountpoint="/host/root"} 250
host_block_device_size_bytes{device="vda"} 4000
host_block_device_size_bytes{device="vdb"} 5000
host_load1 0.2
host_load5 0.3
host_load15 0.4
host_uptime 3600
`
