package policystore

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Address   string
	Password  string
	Namespace string
	Timeout   time.Duration
}

type DomainPolicy struct {
	ConfiguredQPS       float64
	BaseQPS             float64
	QualityFactor       float64
	TransportMultiplier float64
	EffectiveQPS        float64
}

type Client struct {
	address   string
	password  string
	namespace string
	timeout   time.Duration
}

func New(cfg Config) *Client {
	if strings.TrimSpace(cfg.Address) == "" {
		return nil
	}
	namespace := strings.TrimSuffix(strings.TrimSpace(cfg.Namespace), ":")
	if namespace == "" {
		namespace = "webone:frontier"
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Client{
		address:   cfg.Address,
		password:  cfg.Password,
		namespace: namespace,
		timeout:   timeout,
	}
}

func (c *Client) DomainPolicies(ctx context.Context, domains []string) (map[string]DomainPolicy, error) {
	result := make(map[string]DomainPolicy, len(domains))
	if len(domains) == 0 {
		return result, nil
	}
	connection, err := (&net.Dialer{Timeout: c.timeout}).DialContext(ctx, "tcp", c.address)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}
	reader := bufio.NewReader(connection)
	if c.password != "" {
		if err := writeCommand(connection, "AUTH", c.password); err != nil {
			return nil, err
		}
		if _, err := readReply(reader); err != nil {
			return nil, err
		}
	}

	keys := []string{
		"domain_configured_qps",
		"domain_base_qps",
		"domain_quality_factor",
		"domain_transport_multiplier",
		"domain_qps",
	}
	values := make([][]string, len(keys))
	for index, key := range keys {
		args := append([]string{c.namespace + ":" + key}, domains...)
		if err := writeCommand(connection, "HMGET", args...); err != nil {
			return nil, err
		}
		reply, err := readReply(reader)
		if err != nil {
			return nil, err
		}
		items, ok := reply.([]any)
		if !ok || len(items) != len(domains) {
			return nil, fmt.Errorf("unexpected Redis HMGET response for %s", key)
		}
		values[index] = make([]string, len(items))
		for itemIndex, item := range items {
			if item != nil {
				values[index][itemIndex] = fmt.Sprint(item)
			}
		}
	}

	for index, domain := range domains {
		result[domain] = DomainPolicy{
			ConfiguredQPS:       parseFloat(values[0][index]),
			BaseQPS:             parseFloat(values[1][index]),
			QualityFactor:       parseFloat(values[2][index]),
			TransportMultiplier: parseFloat(values[3][index]),
			EffectiveQPS:        parseFloat(values[4][index]),
		}
	}
	return result, nil
}

func writeCommand(writer io.Writer, command string, args ...string) error {
	parts := append([]string{command}, args...)
	var builder strings.Builder
	fmt.Fprintf(&builder, "*%d\r\n", len(parts))
	for _, part := range parts {
		fmt.Fprintf(&builder, "$%d\r\n%s\r\n", len(part), part)
	}
	_, err := io.WriteString(writer, builder.String())
	return err
}

func readReply(reader *bufio.Reader) (any, error) {
	prefix, err := reader.ReadByte()
	if err != nil {
		return nil, err
	}
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	switch prefix {
	case '+':
		return line, nil
	case '-':
		return nil, fmt.Errorf("Redis error: %s", line)
	case ':':
		return strconv.ParseInt(line, 10, 64)
	case '$':
		length, parseErr := strconv.Atoi(line)
		if parseErr != nil {
			return nil, parseErr
		}
		if length < 0 {
			return nil, nil
		}
		payload := make([]byte, length+2)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return nil, err
		}
		return string(payload[:length]), nil
	case '*':
		length, parseErr := strconv.Atoi(line)
		if parseErr != nil {
			return nil, parseErr
		}
		items := make([]any, length)
		for index := range items {
			items[index], err = readReply(reader)
			if err != nil {
				return nil, err
			}
		}
		return items, nil
	default:
		return nil, fmt.Errorf("unexpected Redis reply prefix %q", prefix)
	}
}

func parseFloat(value string) float64 {
	parsed, _ := strconv.ParseFloat(value, 64)
	return parsed
}
