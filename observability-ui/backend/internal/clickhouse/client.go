package clickhouse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client 是 ClickHouse HTTP API 的轻量封装。
type Client struct {
	endpoint   string
	user       string
	password   string
	database   string
	httpClient *http.Client
}

// Config 保存 ClickHouse 连接参数。
type Config struct {
	Endpoint string
	User     string
	Password string
	Database string
	Timeout  time.Duration
}

// New 创建 ClickHouse HTTP 客户端。
func New(cfg Config) *Client {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &Client{
		endpoint: strings.TrimRight(cfg.Endpoint, "/"),
		user:     cfg.User,
		password: cfg.Password,
		database: cfg.Database,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// Ping 使用 SELECT 1 验证 ClickHouse 可用性。
func (c *Client) Ping(ctx context.Context) error {
	var rows []struct {
		Value uint8 `json:"1"`
	}
	if err := c.QueryJSONEachRow(ctx, "SELECT 1", nil, &rows); err != nil {
		return err
	}
	if len(rows) != 1 || rows[0].Value != 1 {
		return fmt.Errorf("unexpected ping result: %+v", rows)
	}
	return nil
}

// QueryJSONEachRow 执行 SQL，并按 JSONEachRow 解析返回结果。
// 最核心的查询
func (c *Client) QueryJSONEachRow(ctx context.Context, query string, params map[string]string, dest any) error {
	// ClickHouse  默认返回格式不一定适合 Go 解析，这里强制加FORMAT JSONEachRow，即每一行输出一个JSON对象
	body, err := c.doQuery(ctx, query+"\nFORMAT JSONEachRow", params)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	value := reflectSlicePtr(dest)
	for {
		item := value.newElem()
		if err := decoder.Decode(item); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("decode clickhouse row: %w", err)
		}
		value.appendElem(item)
	}
	return nil
}

func (c *Client) doQuery(ctx context.Context, query string, params map[string]string) ([]byte, error) {
	endpoint, err := url.Parse(c.endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse clickhouse endpoint: %w", err)
	}
	values := endpoint.Query()
	if c.database != "" {
		values.Set("database", c.database)
	}
	for key, value := range params {
		values.Set("param_"+key, value)
	}
	endpoint.RawQuery = values.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), strings.NewReader(query))
	if err != nil {
		return nil, err
	}
	if c.user != "" {
		req.SetBasicAuth(c.user, c.password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query clickhouse: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("clickhouse status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}
