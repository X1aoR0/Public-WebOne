package policystore

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"testing"
	"time"
)

func TestDomainPoliciesReadsPolicyHashes_BitsUT(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		reader := bufio.NewReader(connection)
		responses := [][]string{
			{"10", "5"},
			{"5", "5"},
			{"0.5", "1"},
			{"0.25", "1"},
			{"1.25", "5"},
		}
		for _, response := range responses {
			if _, readErr := readTestCommand(reader); readErr != nil {
				return
			}
			fmt.Fprintf(connection, "*%d\r\n", len(response))
			for _, value := range response {
				fmt.Fprintf(connection, "$%d\r\n%s\r\n", len(value), value)
			}
		}
	}()

	client := New(Config{
		Address:   listener.Addr().String(),
		Namespace: "webone:test",
		Timeout:   time.Second,
	})
	policies, err := client.DomainPolicies(context.Background(), []string{"a.com", "b.com"})
	if err != nil {
		t.Fatal(err)
	}
	if policies["a.com"].ConfiguredQPS != 10 ||
		policies["a.com"].BaseQPS != 5 ||
		policies["a.com"].QualityFactor != 0.5 ||
		policies["a.com"].TransportMultiplier != 0.25 ||
		policies["a.com"].EffectiveQPS != 1.25 {
		t.Fatalf("a.com policy = %+v", policies["a.com"])
	}
}

func readTestCommand(reader *bufio.Reader) ([]string, error) {
	reply, err := readReply(reader)
	if err != nil {
		return nil, err
	}
	items, ok := reply.([]any)
	if !ok {
		return nil, fmt.Errorf("command is not an array")
	}
	result := make([]string, len(items))
	for index, item := range items {
		result[index] = fmt.Sprint(item)
	}
	return result, nil
}
