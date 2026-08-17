package webone.stream;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Objects;

/**
 * Fetcher 写入 crawl_results topic 的抓取结果事件。
 */
// 定义的Kafka 里的 crawl_results 消息 模型
// 只对接 Fetcher 当前写入 crawl_results 的字段；不保留旧测试协议兼容。
@JsonIgnoreProperties(ignoreUnknown = true)
public class CrawlResultEvent {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public String urlHash;
    public String finalUrl;
    public String domain;
    public Integer statusCode;
    public long elapsedMs;
    public String contentType;
    public long bodySize;
    public String bodySha256;
    public String bodyPath;
    public String errorType;
    public int discoveredLinksCount;
    public long fetchedAt;

    public CrawlResultEvent() {
        this("", "", "", null, 0, "", 0, "", "", null, 0, 0);
    }

    public CrawlResultEvent(
            String urlHash,
            String finalUrl,
            String domain,
            Integer statusCode,
            long elapsedMs,
            String contentType,
            long bodySize,
            String bodySha256,
            String bodyPath,
            String errorType,
            int discoveredLinksCount,
            long fetchedAt
    ) {
        this.urlHash = Objects.requireNonNullElse(urlHash, "");
        this.finalUrl = Objects.requireNonNullElse(finalUrl, "");
        this.domain = Objects.requireNonNullElse(domain, "");
        this.statusCode = statusCode;
        this.elapsedMs = Math.max(elapsedMs, 0);
        this.contentType = Objects.requireNonNullElse(contentType, "");
        this.bodySize = Math.max(bodySize, 0);
        this.bodySha256 = Objects.requireNonNullElse(bodySha256, "");
        this.bodyPath = Objects.requireNonNullElse(bodyPath, "");
        this.errorType = normalizeOptional(errorType);
        this.discoveredLinksCount = Math.max(discoveredLinksCount, 0);
        this.fetchedAt = normalizeEpochMillis(fetchedAt);
    }

    public static CrawlResultEvent fromJson(String json) throws IOException {
        JsonNode payload = OBJECT_MAPPER.readTree(json);
        if (!payload.isObject()) {
            throw new IOException("crawl result event must be a JSON object");
        }

        String finalUrl = firstNonBlankTextValue(payload, "final_url", "url");
        String domain = extractDomain(finalUrl);
        if (domain.isEmpty()) {
            throw new IOException("crawl result event requires domain or a valid final_url/url");
        }

        return new CrawlResultEvent(
                requiredTextValue(payload, "url_hash"),
                finalUrl,
                domain,
                optionalInt(payload, "status_code"),
                requiredLongValue(payload, "elapsed_ms"),
                "",
                requiredLongValue(payload, "body_bytes"),
                textValue(payload, "body_sha256"),
                textValue(payload, "body_path"),
                optionalTextValue(payload, "error_type"),
                linksCount(payload),
                fetchedAtMillis(payload.get("fetched_at"))
        );
    }

    public boolean isSuccessfulFetch() {
        return statusCode != null && statusCode >= 200 && statusCode < 400 && errorType == null;
    }

    public boolean isTimeout() {
        return "timeout".equals(errorType);
    }

    public boolean isHttp4xx() {
        return statusCode != null && statusCode >= 400 && statusCode < 500;
    }

    public boolean isHttp5xx() {
        return statusCode != null && statusCode >= 500 && statusCode < 600;
    }

    public String getUrlHash() {
        return urlHash;
    }

    public String getFinalUrl() {
        return finalUrl;
    }

    public String getDomain() {
        return domain;
    }

    public Integer getStatusCode() {
        return statusCode;
    }

    public long getElapsedMs() {
        return elapsedMs;
    }

    public String getContentType() {
        return contentType;
    }

    public long getBodySize() {
        return bodySize;
    }

    public String getBodySha256() {
        return bodySha256;
    }

    public String getBodyPath() {
        return bodyPath;
    }

    public String getErrorType() {
        return errorType;
    }

    public int getDiscoveredLinksCount() {
        return discoveredLinksCount;
    }

    public long getFetchedAt() {
        return fetchedAt;
    }

    private static String normalizeOptional(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return value;
    }

    private static String textValue(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        return value == null || value.isNull() ? "" : value.asText("");
    }

    private static String requiredTextValue(JsonNode payload, String field) throws IOException {
        String value = textValue(payload, field);
        if (value.isBlank()) {
            throw new IOException(field + " must be a non-empty string");
        }
        return value;
    }

    private static String optionalTextValue(JsonNode payload, String field) {
        return normalizeOptional(textValue(payload, field));
    }

    private static String firstNonBlankTextValue(JsonNode payload, String primary, String fallback) throws IOException {
        String value = textValue(payload, primary);
        if (!value.isBlank()) {
            return value;
        }
        value = textValue(payload, fallback);
        if (!value.isBlank()) {
            return value;
        }
        throw new IOException(primary + " or " + fallback + " must be a non-empty string");
    }

    private static Integer optionalInt(JsonNode payload, String field) throws IOException {
        JsonNode value = payload.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.canConvertToInt()) {
            throw new IOException(field + " must be an integer");
        }
        return value.intValue();
    }

    private static long requiredLongValue(JsonNode payload, String field) throws IOException {
        JsonNode value = payload.get(field);
        if (value == null || value.isNull()) {
            throw new IOException(field + " must be an integer");
        }
        if (!value.canConvertToLong()) {
            throw new IOException(field + " must be an integer");
        }
        return value.longValue();
    }

    private static int linksCount(JsonNode payload) throws IOException {
        JsonNode links = payload.get("links");
        if (links == null || links.isNull()) {
            return 0;
        }
        if (!links.isArray()) {
            throw new IOException("links must be an array");
        }
        return links.size();
    }

    private static long fetchedAtMillis(JsonNode value) throws IOException {
        if (value == null || value.isNull()) {
            throw new IOException("fetched_at must be an epoch timestamp or ISO-8601 string");
        }
        if (value.isIntegralNumber()) {
            return normalizeEpochMillis(value.longValue());
        }
        if (!value.isTextual() || value.asText().isBlank()) {
            throw new IOException("fetched_at must be an epoch timestamp or ISO-8601 string");
        }
        try {
            return Instant.parse(value.asText()).toEpochMilli();
        } catch (DateTimeException exc) {
            throw new IOException("fetched_at must be an epoch timestamp or ISO-8601 string", exc);
        }
    }

    private static long normalizeEpochMillis(long value) {
        long nonNegative = Math.max(value, 0);
        if (nonNegative > 0 && nonNegative < 100_000_000_000L) {
            return nonNegative * 1000;
        }
        return nonNegative;
    }

    private static String extractDomain(String url) {
        if (url == null || url.isBlank()) {
            return "";
        }
        try {
            return Objects.requireNonNullElse(new URI(url).getHost(), "").toLowerCase();
        } catch (URISyntaxException exc) {
            return "";
        }
    }

    @Override
    public String toString() {
        return "CrawlResultEvent{"
                + "urlHash='" + urlHash + '\''
                + ", finalUrl='" + finalUrl + '\''
                + ", domain='" + domain + '\''
                + ", statusCode=" + statusCode
                + ", elapsedMs=" + elapsedMs
                + ", contentType='" + contentType + '\''
                + ", bodySize=" + bodySize
                + ", bodyPath='" + bodyPath + '\''
                + ", errorType='" + errorType + '\''
                + ", discoveredLinksCount=" + discoveredLinksCount
                + ", fetchedAt=" + fetchedAt
                + '}';
    }
}
