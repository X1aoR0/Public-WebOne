package components

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProbeAllReturnsConfiguredAndUnconfiguredComponents_BitsUT(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer httpServer.Close()

	redisListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer redisListener.Close()
	go func() {
		connection, acceptErr := redisListener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		reader := bufio.NewReader(connection)
		_, _ = reader.ReadString('\n')
		_, _ = reader.ReadString('\n')
		_, _ = reader.ReadString('\n')
		_, _ = fmt.Fprint(connection, "+PONG\r\n")
	}()

	tcpListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcpListener.Close()
	go func() {
		connection, acceptErr := tcpListener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		var sizeBuffer [4]byte
		if _, readErr := io.ReadFull(connection, sizeBuffer[:]); readErr != nil {
			return
		}
		request := make([]byte, binary.BigEndian.Uint32(sizeBuffer[:]))
		if _, readErr := io.ReadFull(connection, request); readErr != nil {
			return
		}
		response := make([]byte, 10)
		binary.BigEndian.PutUint32(response[0:4], 6)
		copy(response[4:8], request[4:8])
		binary.BigEndian.PutUint16(response[8:10], 0)
		_, _ = connection.Write(response)
	}()

	mysqlListener := newMySQLHandshakeListener(t)
	defer mysqlListener.Close()

	prober := New(Config{
		VectorHealthURL:     httpServer.URL,
		VectorECS2HealthURL: httpServer.URL,
		VectorECS3HealthURL: httpServer.URL,
		RedisAddress:        redisListener.Addr().String(),
		KafkaAddress:        tcpListener.Addr().String(),
		FrontierHealthURL:   httpServer.URL,
		PolicyHealthURL:     httpServer.URL,
		PolicyMySQLAddress:  mysqlListener.Addr().String(),
		MinIOHealthURL:      httpServer.URL,
		FlinkHealthURL:      httpServer.URL,
		CleanerHealthURL:    httpServer.URL,
		// IdentityHealthURL 与 IdentityMySQLAddress 故意留空,验证 unconfigured 分支。
		Timeout: time.Second,
	})
	results := prober.ProbeAll(context.Background())

	if len(results) != 13 {
		t.Fatalf("results = %+v", results)
	}
	// 已配置的探针:Vector(0)/VectorECS2(1)/VectorECS3(2)/Redis(3)/Kafka(4)/
	// Frontier(5)/Policy(6)/PolicyMySQL(7)/MinIO(8)/Flink(9)/Cleaner(10) 应全部 healthy。
	for _, index := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10} {
		if results[index].Status != StatusHealthy {
			t.Fatalf("result[%d] = %+v", index, results[index])
		}
	}
	if results[11].Status != StatusUnconfigured {
		t.Fatalf("identity result = %+v", results[11])
	}
	if results[12].Status != StatusUnconfigured {
		t.Fatalf("identity mysql result = %+v", results[12])
	}
}

// newMySQLHandshakeListener 返回一个只发一次 MySQL Initial Handshake Packet 的 mock listener。
func newMySQLHandshakeListener(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		// payload: protocol version(10) + "8.4.0\x00"。
		payload := append([]byte{10}, []byte("8.4.0")...)
		payload = append(payload, 0)
		packet := []byte{byte(len(payload)), 0, 0, 0}
		packet = append(packet, payload...)
		_, _ = connection.Write(packet)
	}()
	return listener
}

func TestProbeAllAuthenticatesRedisWhenPasswordConfigured_BitsUT(t *testing.T) {
	redisListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer redisListener.Close()
	go func() {
		connection, acceptErr := redisListener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		reader := bufio.NewReader(connection)
		parts := readRedisCommand(t, reader)
		if len(parts) == 2 && parts[0] == "AUTH" && parts[1] == "redis-secret" {
			_, _ = fmt.Fprint(connection, "+OK\r\n")
		}
		_ = readRedisCommand(t, reader)
		_, _ = fmt.Fprint(connection, "+PONG\r\n")
	}()

	prober := New(Config{
		RedisAddress:  redisListener.Addr().String(),
		RedisPassword: "redis-secret",
		Timeout:       time.Second,
	})
	results := prober.ProbeAll(context.Background())

	redis := componentByName(t, results, "Redis")
	if redis.Status != StatusHealthy {
		t.Fatalf("redis result = %+v", redis)
	}
}

func componentByName(t *testing.T, components []Component, name string) Component {
	t.Helper()
	for _, component := range components {
		if component.Name == name {
			return component
		}
	}
	t.Fatalf("component %q not found in %+v", name, components)
	return Component{}
}

func readRedisCommand(t *testing.T, reader *bufio.Reader) []string {
	t.Helper()
	header, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if _, err := fmt.Sscanf(header, "*%d\r\n", &count); err != nil {
		t.Fatal(err)
	}
	parts := make([]string, 0, count)
	for index := 0; index < count; index++ {
		lengthLine, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		var length int
		if _, err := fmt.Sscanf(lengthLine, "$%d\r\n", &length); err != nil {
			t.Fatal(err)
		}
		buffer := make([]byte, length+2)
		if _, err := io.ReadFull(reader, buffer); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, string(buffer[:length]))
	}
	return parts
}
