package webone.cleaner;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Normalizes extracted links before seed freshness diffing. */
public final class LinkNormalizer {
    private static final Set<String> TRACKING_QUERY_KEYS = Set.of(
            "utm_source",
            "utm_medium",
            "utm_campaign",
            "utm_term",
            "utm_content"
    );

    private LinkNormalizer() {
    }

    public static List<String> normalizeLinks(List<String> links) {
        if (links == null || links.isEmpty()) {
            return List.of();
        }
        return links.stream()
                .map(LinkNormalizer::normalizeUrl)
                .filter(value -> !value.isEmpty())
                .distinct()
                .sorted()
                .toList();
    }

    public static String normalizeUrl(String raw) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        try {
            URI uri = new URI(raw.trim());
            String scheme = lower(uri.getScheme());
            String host = lower(uri.getHost());
            if (scheme.isEmpty() || host.isEmpty()) {
                return "";
            }
            int port = defaultPort(scheme, uri.getPort());
            String path = normalizePath(uri.getRawPath());
            String query = normalizeQuery(uri.getRawQuery());
            return new URI(scheme, null, host, port, path, query, null).toString();
        } catch (URISyntaxException | IllegalArgumentException exception) {
            return "";
        }
    }

    private static String lower(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }

    private static int defaultPort(String scheme, int port) {
        if (("http".equals(scheme) && port == 80) || ("https".equals(scheme) && port == 443)) {
            return -1;
        }
        return port;
    }

    private static String normalizePath(String rawPath) {
        if (rawPath == null || rawPath.isBlank()) {
            return "/";
        }
        if (rawPath.length() > 1 && rawPath.endsWith("/")) {
            return rawPath.substring(0, rawPath.length() - 1);
        }
        return rawPath;
    }

    private static String normalizeQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return null;
        }
        List<String> values = new ArrayList<>();
        for (String part : rawQuery.split("&")) {
            if (part.isBlank()) {
                continue;
            }
            String key = part;
            int separator = part.indexOf('=');
            if (separator >= 0) {
                key = part.substring(0, separator);
            }
            if (TRACKING_QUERY_KEYS.contains(key.toLowerCase(Locale.ROOT))) {
                continue;
            }
            values.add(part);
        }
        if (values.isEmpty()) {
            return null;
        }
        values.sort(Comparator.naturalOrder());
        return String.join("&", values);
    }
}
