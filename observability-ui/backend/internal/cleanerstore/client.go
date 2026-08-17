package cleanerstore

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"
)

const emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
const rejectSampleLimit = 3

// Document 是 Cleaner 小时快照中的一条高质量文本。
type Document struct {
	Rank           int      `json:"rank"`
	URL            string   `json:"url"`
	Domain         string   `json:"domain"`
	Title          string   `json:"title"`
	MainTitle      string   `json:"main_title"`
	FetchedAt      string   `json:"fetched_at"`
	QualityScore   float64  `json:"quality_score"`
	QualityTier    string   `json:"quality_tier"`
	QualityReasons []string `json:"quality_reasons"`
	PageType       string   `json:"page_type"`
	MainTextLength int64    `json:"main_text_length"`
	TextLength     int64    `json:"text_length"`
	MainText       string   `json:"main_text"`
}

// CountItem 是前端展示用的轻量分组计数。
type CountItem struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

// Snapshot 是 Dashboard 展示所需的小时列表和选中小时 Top 10。
type Snapshot struct {
	Hour      string     `json:"hour"`
	Hours     []string   `json:"hours"`
	Items     []Document `json:"items"`
	UpdatedAt string     `json:"updated_at"`
}

// LlmReviewDocument 是 cleaner-service 写入 silver/llm_review 的单条评审事实。
type LlmReviewDocument struct {
	Rank               int     `json:"rank"`
	URL                string  `json:"url"`
	URLHash            string  `json:"url_hash"`
	FinalURL           string  `json:"final_url"`
	Domain             string  `json:"domain"`
	TitleHint          string  `json:"title_hint"`
	PromptVersion      string  `json:"prompt_version"`
	Model              string  `json:"model"`
	Decision           string  `json:"decision"`
	PageType           string  `json:"page_type"`
	Score              int     `json:"score"`
	Confidence         float64 `json:"confidence"`
	TrainingText       string  `json:"training_text"`
	TrainingTextLength int     `json:"training_text_length"`
	Reason             string  `json:"reason"`
	PreparedTextLength int     `json:"prepared_text_length"`
	FetchedAt          string  `json:"fetched_at"`
	ReviewedAt         string  `json:"reviewed_at"`
}

// LlmReviewSummary 汇总一个小时内已经落到 MinIO 的 review 事实。
type LlmReviewSummary struct {
	TotalReviews      int         `json:"total_reviews"`
	Accepted          int         `json:"accepted"`
	Rejected          int         `json:"rejected"`
	AIReviewed        int         `json:"ai_reviewed"`
	LocalRejected     int         `json:"local_rejected"`
	AcceptRate        float64     `json:"accept_rate"`
	AverageScore      float64     `json:"average_score"`
	TrainingTextChars int         `json:"training_text_chars"`
	PageTypes         []CountItem `json:"page_types"`
	TopDomains        []CountItem `json:"top_domains"`
}

// LlmReviewSnapshot 是 cleaner-service LLM review 的小时观测快照。
type LlmReviewSnapshot struct {
	Hour          string              `json:"hour"`
	Hours         []string            `json:"hours"`
	Summary       LlmReviewSummary    `json:"summary"`
	TopAccepted   []LlmReviewDocument `json:"top_accepted"`
	RejectSamples []LlmReviewDocument `json:"reject_samples"`
	UpdatedAt     string              `json:"updated_at"`
}

// Config 保存只读 MinIO 连接参数。
type Config struct {
	Endpoint     string
	AccessKey    string
	SecretKey    string
	Bucket       string
	Prefix       string
	ReviewPrefix string
	Region       string
	Timeout      time.Duration
}

// Client 通过兼容 S3 的 HTTP API 读取 Cleaner 轻量 JSON 快照。
type Client struct {
	endpoint     *url.URL
	accessKey    string
	secretKey    string
	bucket       string
	prefix       string
	reviewPrefix string
	region       string
	http         *http.Client
	now          func() time.Time
}

// New 创建 Cleaner 快照客户端。配置不完整时返回 nil，方便本地不启用 MinIO。
func New(cfg Config) *Client {
	if strings.TrimSpace(cfg.Endpoint) == "" ||
		strings.TrimSpace(cfg.AccessKey) == "" ||
		strings.TrimSpace(cfg.SecretKey) == "" {
		return nil
	}
	endpoint, err := url.Parse(strings.TrimRight(cfg.Endpoint, "/"))
	if err != nil || endpoint.Scheme == "" || endpoint.Host == "" {
		return nil
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	bucket := strings.Trim(strings.TrimSpace(cfg.Bucket), "/")
	if bucket == "" {
		bucket = "webone"
	}
	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	if prefix == "" {
		prefix = "silver/basic_text"
	}
	reviewPrefix := strings.Trim(strings.TrimSpace(cfg.ReviewPrefix), "/")
	if reviewPrefix == "" {
		reviewPrefix = "silver/llm_review"
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	return &Client{
		endpoint:     endpoint,
		accessKey:    cfg.AccessKey,
		secretKey:    cfg.SecretKey,
		bucket:       bucket,
		prefix:       prefix,
		reviewPrefix: reviewPrefix,
		region:       region,
		http:         &http.Client{Timeout: cfg.Timeout},
		now:          time.Now,
	}
}

// Snapshot 返回指定小时的 Top 10；hour 为空时选择最新小时。
func (c *Client) Snapshot(ctx context.Context, hour string) (Snapshot, error) {
	objects, err := c.listTopDocumentObjects(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	hours := make([]string, 0, len(objects))
	for itemHour := range objects {
		hours = append(hours, itemHour)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(hours)))
	if len(hours) == 0 {
		return Snapshot{Hours: []string{}, Items: []Document{}}, nil
	}
	if hour == "" {
		hour = hours[0]
	}
	object, ok := objects[hour]
	if !ok {
		return Snapshot{}, fmt.Errorf("cleaner hour %q is not available", hour)
	}
	documents, err := c.readDocuments(ctx, object.key)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Hour:      hour,
		Hours:     hours,
		Items:     documents,
		UpdatedAt: object.updatedAt.UTC().Format(time.RFC3339),
	}, nil
}

// LlmReviewSnapshot 返回指定小时的 LLM review 观测；hour 为空时选择最新小时。
func (c *Client) LlmReviewSnapshot(ctx context.Context, hour string, limit int) (LlmReviewSnapshot, error) {
	if limit <= 0 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}
	objects, err := c.listLlmReviewObjects(ctx)
	if err != nil {
		return LlmReviewSnapshot{}, err
	}
	hours := make([]string, 0, len(objects))
	for itemHour := range objects {
		hours = append(hours, itemHour)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(hours)))
	if len(hours) == 0 {
		return LlmReviewSnapshot{Hours: []string{}, TopAccepted: []LlmReviewDocument{}, RejectSamples: []LlmReviewDocument{}}, nil
	}
	if hour == "" {
		hour = hours[0]
	}
	selected, ok := objects[hour]
	if !ok {
		return LlmReviewSnapshot{}, fmt.Errorf("cleaner llm review hour %q is not available", hour)
	}
	reviews := make([]LlmReviewDocument, 0, len(selected))
	var updatedAt time.Time
	for _, object := range selected {
		review, err := c.readLlmReview(ctx, object.key)
		if err != nil {
			return LlmReviewSnapshot{}, err
		}
		reviews = append(reviews, review)
		if object.updatedAt.After(updatedAt) {
			updatedAt = object.updatedAt
		}
	}
	topAccepted := topAcceptedReviews(reviews, limit)
	rejectSamples := topRejectSamples(reviews, rejectSampleLimit)
	updatedAtText := ""
	if !updatedAt.IsZero() {
		updatedAtText = updatedAt.UTC().Format(time.RFC3339)
	}
	return LlmReviewSnapshot{
		Hour:          hour,
		Hours:         hours,
		Summary:       summarizeLlmReviews(reviews),
		TopAccepted:   topAccepted,
		RejectSamples: rejectSamples,
		UpdatedAt:     updatedAtText,
	}, nil
}

type cleanerObject struct {
	key       string
	updatedAt time.Time
}

type listBucketResult struct {
	Contents []struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
	} `xml:"Contents"`
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
}

func (c *Client) listTopDocumentObjects(ctx context.Context) (map[string]cleanerObject, error) {
	result := make(map[string]cleanerObject)
	token := ""
	for {
		query := url.Values{
			"list-type": {"2"},
			"prefix":    {c.prefix + "/run="},
		}
		if token != "" {
			query.Set("continuation-token", token)
		}
		body, err := c.do(ctx, http.MethodGet, "", query)
		if err != nil {
			return nil, fmt.Errorf("list cleaner snapshots: %w", err)
		}
		var listing listBucketResult
		if err := xml.Unmarshal(body, &listing); err != nil {
			return nil, fmt.Errorf("decode cleaner snapshot listing: %w", err)
		}
		for _, object := range listing.Contents {
			hour, ok := c.hourFromKey(object.Key)
			if !ok {
				continue
			}
			updatedAt, _ := time.Parse(time.RFC3339, object.LastModified)
			existing, exists := result[hour]
			if !exists || updatedAt.After(existing.updatedAt) {
				result[hour] = cleanerObject{key: object.Key, updatedAt: updatedAt}
			}
		}
		if !listing.IsTruncated || listing.NextContinuationToken == "" {
			return result, nil
		}
		token = listing.NextContinuationToken
	}
}

func (c *Client) listLlmReviewObjects(ctx context.Context) (map[string][]cleanerObject, error) {
	result := make(map[string][]cleanerObject)
	token := ""
	for {
		query := url.Values{
			"list-type": {"2"},
			"prefix":    {c.reviewPrefix + "/date="},
		}
		if token != "" {
			query.Set("continuation-token", token)
		}
		body, err := c.do(ctx, http.MethodGet, "", query)
		if err != nil {
			return nil, fmt.Errorf("list cleaner llm reviews: %w", err)
		}
		var listing listBucketResult
		if err := xml.Unmarshal(body, &listing); err != nil {
			return nil, fmt.Errorf("decode cleaner llm review listing: %w", err)
		}
		for _, object := range listing.Contents {
			hour, ok := c.llmReviewHourFromKey(object.Key)
			if !ok {
				continue
			}
			updatedAt, _ := time.Parse(time.RFC3339, object.LastModified)
			result[hour] = append(result[hour], cleanerObject{key: object.Key, updatedAt: updatedAt})
		}
		if !listing.IsTruncated || listing.NextContinuationToken == "" {
			return result, nil
		}
		token = listing.NextContinuationToken
	}
}

func (c *Client) hourFromKey(key string) (string, bool) {
	base := c.prefix + "/run="
	if !strings.HasPrefix(key, base) {
		return "", false
	}
	remaining := strings.TrimPrefix(key, base)
	separator := strings.IndexByte(remaining, '/')
	if separator <= 0 {
		return "", false
	}
	hour := remaining[:separator]
	suffix := remaining[separator+1:]
	if !strings.HasPrefix(suffix, "top_documents/part-") || !strings.HasSuffix(suffix, ".json") {
		return "", false
	}
	if _, err := time.Parse("2006-01-02T15", hour); err != nil {
		return "", false
	}
	return hour, true
}

func (c *Client) llmReviewHourFromKey(key string) (string, bool) {
	base := c.reviewPrefix + "/date="
	if !strings.HasPrefix(key, base) {
		return "", false
	}
	remaining := strings.TrimPrefix(key, base)
	datePart, rest, ok := strings.Cut(remaining, "/hour=")
	if !ok || datePart == "" {
		return "", false
	}
	hourPart, suffix, ok := strings.Cut(rest, "/")
	if !ok || len(hourPart) != 2 || !strings.HasSuffix(suffix, ".json") {
		return "", false
	}
	hour := datePart + "T" + hourPart
	if _, err := time.Parse("2006-01-02T15", hour); err != nil {
		return "", false
	}
	return hour, true
}

func (c *Client) readDocuments(ctx context.Context, key string) ([]Document, error) {
	body, err := c.do(ctx, http.MethodGet, key, nil)
	if err != nil {
		return nil, fmt.Errorf("read cleaner snapshot: %w", err)
	}
	documents := make([]Document, 0, 10)
	scanner := bufio.NewScanner(strings.NewReader(string(body)))
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "" {
			continue
		}
		var document Document
		if err := json.Unmarshal(scanner.Bytes(), &document); err != nil {
			return nil, fmt.Errorf("decode cleaner document: %w", err)
		}
		document.Rank = len(documents) + 1
		documents = append(documents, document)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan cleaner snapshot: %w", err)
	}
	return documents, nil
}

func (c *Client) readLlmReview(ctx context.Context, key string) (LlmReviewDocument, error) {
	body, err := c.do(ctx, http.MethodGet, key, nil)
	if err != nil {
		return LlmReviewDocument{}, fmt.Errorf("read cleaner llm review: %w", err)
	}
	var document LlmReviewDocument
	if err := json.Unmarshal(bytesTrimSpace(body), &document); err != nil {
		return LlmReviewDocument{}, fmt.Errorf("decode cleaner llm review: %w", err)
	}
	document.TrainingTextLength = len([]rune(document.TrainingText))
	document.PreparedTextLength = preparedTextLength(body)
	return document, nil
}

func summarizeLlmReviews(reviews []LlmReviewDocument) LlmReviewSummary {
	var summary LlmReviewSummary
	pageTypes := map[string]int{}
	domains := map[string]int{}
	scoreTotal := 0
	for _, review := range reviews {
		summary.TotalReviews++
		scoreTotal += review.Score
		if strings.EqualFold(review.Decision, "accept") {
			summary.Accepted++
			summary.TrainingTextChars += review.TrainingTextLength
		} else {
			summary.Rejected++
		}
		if review.Model == "local-filter" {
			summary.LocalRejected++
		} else {
			summary.AIReviewed++
		}
		pageType := valueOrUnknown(review.PageType)
		pageTypes[pageType]++
		domain := valueOrUnknown(review.Domain)
		domains[domain]++
	}
	if summary.TotalReviews > 0 {
		summary.AcceptRate = float64(summary.Accepted) / float64(summary.TotalReviews)
		summary.AverageScore = float64(scoreTotal) / float64(summary.TotalReviews)
	}
	summary.PageTypes = topCounts(pageTypes, 8)
	summary.TopDomains = topCounts(domains, 8)
	return summary
}

func topAcceptedReviews(reviews []LlmReviewDocument, limit int) []LlmReviewDocument {
	items := make([]LlmReviewDocument, 0, len(reviews))
	for _, review := range reviews {
		if strings.EqualFold(review.Decision, "accept") {
			items = append(items, review)
		}
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Score != items[j].Score {
			return items[i].Score > items[j].Score
		}
		if items[i].Confidence != items[j].Confidence {
			return items[i].Confidence > items[j].Confidence
		}
		if items[i].TrainingTextLength != items[j].TrainingTextLength {
			return items[i].TrainingTextLength > items[j].TrainingTextLength
		}
		return items[i].ReviewedAt > items[j].ReviewedAt
	})
	return rankAndLimit(items, limit)
}

func topRejectSamples(reviews []LlmReviewDocument, limit int) []LlmReviewDocument {
	items := make([]LlmReviewDocument, 0, len(reviews))
	for _, review := range reviews {
		if strings.EqualFold(review.Decision, "reject") && isDisplayableRejectPageType(review.PageType) {
			items = append(items, review)
		}
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Score != items[j].Score {
			return items[i].Score < items[j].Score
		}
		if items[i].Confidence != items[j].Confidence {
			return items[i].Confidence > items[j].Confidence
		}
		return items[i].ReviewedAt > items[j].ReviewedAt
	})
	return rankAndLimit(items, limit)
}

func isDisplayableRejectPageType(pageType string) bool {
	return strings.EqualFold(pageType, "junk_page") || strings.EqualFold(pageType, "sso_or_login")
}

func rankAndLimit(items []LlmReviewDocument, limit int) []LlmReviewDocument {
	if len(items) > limit {
		items = items[:limit]
	}
	for index := range items {
		items[index].Rank = index + 1
	}
	return items
}

func topCounts(counts map[string]int, limit int) []CountItem {
	items := make([]CountItem, 0, len(counts))
	for name, count := range counts {
		items = append(items, CountItem{Name: name, Count: count})
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Count != items[j].Count {
			return items[i].Count > items[j].Count
		}
		return items[i].Name < items[j].Name
	})
	if len(items) > limit {
		return items[:limit]
	}
	return items
}

func valueOrUnknown(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	return value
}

func bytesTrimSpace(body []byte) []byte {
	return []byte(strings.TrimSpace(string(body)))
}

func preparedTextLength(body []byte) int {
	var raw struct {
		PreparedText string `json:"prepared_text"`
	}
	if err := json.Unmarshal(bytesTrimSpace(body), &raw); err != nil {
		return 0
	}
	return len([]rune(raw.PreparedText))
}

func (c *Client) do(ctx context.Context, method string, objectKey string, query url.Values) ([]byte, error) {
	requestURL := *c.endpoint
	requestURL.Path = path.Join(c.endpoint.Path, c.bucket, objectKey)
	if objectKey == "" {
		requestURL.Path += "/"
	}
	requestURL.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, method, requestURL.String(), nil)
	if err != nil {
		return nil, err
	}
	c.sign(request, c.now().UTC())
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 20*1024*1024))
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("minio status %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func (c *Client) sign(request *http.Request, now time.Time) {
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	request.Header.Set("x-amz-content-sha256", emptyPayloadSHA256)
	request.Header.Set("x-amz-date", amzDate)

	canonicalHeaders := "host:" + request.Host + "\n" +
		"x-amz-content-sha256:" + emptyPayloadSHA256 + "\n" +
		"x-amz-date:" + amzDate + "\n"
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalRequest := request.Method + "\n" +
		awsURIEncode(request.URL.Path, false) + "\n" +
		request.URL.Query().Encode() + "\n" +
		canonicalHeaders + "\n" +
		signedHeaders + "\n" +
		emptyPayloadSHA256
	scope := date + "/" + c.region + "/s3/aws4_request"
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + sha256Hex(canonicalRequest)
	signingKey := hmacSHA256([]byte("AWS4"+c.secretKey), date)
	signingKey = hmacSHA256(signingKey, c.region)
	signingKey = hmacSHA256(signingKey, "s3")
	signingKey = hmacSHA256(signingKey, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
	request.Header.Set(
		"Authorization",
		"AWS4-HMAC-SHA256 Credential="+c.accessKey+"/"+scope+
			", SignedHeaders="+signedHeaders+", Signature="+signature,
	)
}

func sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, value string) []byte {
	hash := hmac.New(sha256.New, key)
	_, _ = hash.Write([]byte(value))
	return hash.Sum(nil)
}

func awsURIEncode(value string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var encoded strings.Builder
	encoded.Grow(len(value))
	for index := 0; index < len(value); index++ {
		character := value[index]
		if (character >= 'A' && character <= 'Z') ||
			(character >= 'a' && character <= 'z') ||
			(character >= '0' && character <= '9') ||
			character == '-' || character == '_' || character == '.' || character == '~' ||
			(character == '/' && !encodeSlash) {
			encoded.WriteByte(character)
			continue
		}
		encoded.WriteByte('%')
		encoded.WriteByte(hexDigits[character>>4])
		encoded.WriteByte(hexDigits[character&0x0f])
	}
	return encoded.String()
}

var errUnconfigured = errors.New("cleaner snapshot store is not configured")

// UnconfiguredError 用于 API 在未配置 MinIO 时返回明确提示。
func UnconfiguredError() error {
	return errUnconfigured
}
