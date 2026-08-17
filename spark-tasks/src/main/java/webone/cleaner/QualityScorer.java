package webone.cleaner;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** 仅依赖已抽取正文的轻量质量评分器，不重新解析 HTML。 */
public final class QualityScorer {
    public static final String TIER_HIGH = "high";
    public static final String TIER_MEDIUM = "medium";
    public static final String TIER_LOW = "low";

    private static final Pattern WHITESPACE = Pattern.compile("\\s+");
    private static final Pattern BOILERPLATE =
            Pattern.compile("(copyright|版权所有|备案|登录|注册|导航|菜单|扫一扫|技术支持|隐私|版权声明)",
                    Pattern.CASE_INSENSITIVE);

    private QualityScorer() {
    }

    public static QualityFeatures score(
            String mainText,
            List<String> mainParagraphs,
            int mainLinkCount,
            long mainLinkTextLength,
            String pageType
    ) {
        String text = normalize(mainText);
        List<String> paragraphs = normalizeParagraphs(mainParagraphs, text);
        List<String> reasons = new ArrayList<>();

        int textLength = text.length();
        int paragraphCount = paragraphs.size();
        double avgParagraphLength = paragraphCount == 0
                ? 0.0
                : (double) paragraphs.stream().mapToInt(String::length).sum() / paragraphCount;
        int linkCount = Math.max(mainLinkCount, 0);
        double linkTextRatio = ratio(Math.max(mainLinkTextLength, 0L), Math.max(textLength, 1));
        double duplicateLineRatio = duplicateLineRatio(paragraphs);
        double controlCharRatio = charRatio(text, QualityScorer::isControlChar);
        double replacementCharRatio = charRatio(text, ch -> ch == '\uFFFD');
        double punctuationRatio = charRatio(text, QualityScorer::isPunctuation);
        double cjkRatio = charRatio(text, QualityScorer::isCjk);
        double digitRatio = charRatio(text, Character::isDigit);
        double boilerplateScore = boilerplateScore(text, pageType, linkTextRatio);

        double score = 1.0;
        if (textLength < 200) {
            score -= 0.28;
            reasons.add("short_main_text");
        } else if (textLength < 600) {
            score -= 0.12;
            reasons.add("modest_main_text");
        }
        if (paragraphCount < 2) {
            score -= 0.15;
            reasons.add("few_paragraphs");
        }
        if (avgParagraphLength > 1200) {
            score -= 0.08;
            reasons.add("very_long_paragraphs");
        }
        if (duplicateLineRatio > 0.35) {
            score -= 0.18;
            reasons.add("duplicate_lines");
        }
        if (linkTextRatio > 0.35) {
            score -= 0.22;
            reasons.add("high_link_text_ratio");
        }
        if (replacementCharRatio > 0.01) {
            score -= 0.25;
            reasons.add("replacement_characters");
        }
        if (controlCharRatio > 0.005) {
            score -= 0.18;
            reasons.add("control_characters");
        }
        if (digitRatio > 0.45) {
            score -= 0.10;
            reasons.add("digit_heavy");
        }
        if (boilerplateScore > 0.45) {
            score -= 0.20;
            reasons.add("boilerplate_heavy");
        }
        if ("list".equals(pageType)) {
            score -= 0.12;
            reasons.add("list_page");
        }
        if ("other".equals(pageType) && textLength < 800) {
            score -= 0.08;
            reasons.add("uncertain_page_type");
        }

        score = clamp(score, 0.0, 1.0);
        if (reasons.isEmpty()) {
            reasons.add("ok");
        }
        return new QualityFeatures(
                sha256(text),
                paragraphCount,
                round(avgParagraphLength),
                linkCount,
                round(linkTextRatio),
                round(duplicateLineRatio),
                round(controlCharRatio),
                round(replacementCharRatio),
                round(punctuationRatio),
                round(cjkRatio),
                round(digitRatio),
                round(boilerplateScore),
                round(score),
                tier(score),
                List.copyOf(reasons)
        );
    }

    private static List<String> normalizeParagraphs(List<String> rawParagraphs, String fallbackText) {
        List<String> values = new ArrayList<>();
        if (rawParagraphs != null) {
            for (String paragraph : rawParagraphs) {
                String normalized = normalize(paragraph);
                if (!normalized.isEmpty()) {
                    values.add(normalized);
                }
            }
        }
        if (values.isEmpty() && !fallbackText.isEmpty()) {
            values.add(fallbackText);
        }
        return values;
    }

    private static String normalize(String value) {
        if (value == null || value.isBlank()) {
            return "";
        }
        return WHITESPACE.matcher(value).replaceAll(" ").trim();
    }

    private static double duplicateLineRatio(List<String> paragraphs) {
        if (paragraphs.isEmpty()) {
            return 0.0;
        }
        Set<String> seen = new HashSet<>();
        int duplicates = 0;
        for (String paragraph : paragraphs) {
            String key = paragraph.toLowerCase(Locale.ROOT);
            if (!seen.add(key)) {
                duplicates++;
            }
        }
        return (double) duplicates / paragraphs.size();
    }

    private static double boilerplateScore(String text, String pageType, double linkTextRatio) {
        if (text.isEmpty()) {
            return 1.0;
        }
        int matches = 0;
        java.util.regex.Matcher matcher = BOILERPLATE.matcher(text);
        while (matcher.find()) {
            matches++;
        }
        double keywordScore = Math.min(1.0, matches / 6.0);
        double pageTypeScore = "list".equals(pageType) ? 0.35 : 0.0;
        return clamp(keywordScore * 0.55 + linkTextRatio * 0.35 + pageTypeScore, 0.0, 1.0);
    }

    private static double charRatio(String text, CharPredicate predicate) {
        if (text.isEmpty()) {
            return 0.0;
        }
        int matches = 0;
        int total = 0;
        for (int offset = 0; offset < text.length(); ) {
            int codePoint = text.codePointAt(offset);
            if (predicate.test(codePoint)) {
                matches++;
            }
            total++;
            offset += Character.charCount(codePoint);
        }
        return (double) matches / total;
    }

    private static boolean isControlChar(int codePoint) {
        return Character.isISOControl(codePoint) && !Character.isWhitespace(codePoint);
    }

    private static boolean isPunctuation(int codePoint) {
        int type = Character.getType(codePoint);
        return type == Character.CONNECTOR_PUNCTUATION
                || type == Character.DASH_PUNCTUATION
                || type == Character.START_PUNCTUATION
                || type == Character.END_PUNCTUATION
                || type == Character.INITIAL_QUOTE_PUNCTUATION
                || type == Character.FINAL_QUOTE_PUNCTUATION
                || type == Character.OTHER_PUNCTUATION;
    }

    private static boolean isCjk(int codePoint) {
        Character.UnicodeScript script = Character.UnicodeScript.of(codePoint);
        return script == Character.UnicodeScript.HAN
                || script == Character.UnicodeScript.HIRAGANA
                || script == Character.UnicodeScript.KATAKANA
                || script == Character.UnicodeScript.HANGUL;
    }

    private static double ratio(long numerator, long denominator) {
        return denominator <= 0 ? 0.0 : (double) numerator / denominator;
    }

    private static double clamp(double value, double min, double max) {
        return Math.max(min, Math.min(max, value));
    }

    private static double round(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }

    private static String tier(double score) {
        if (score >= 0.80) {
            return TIER_HIGH;
        }
        if (score >= 0.5) {
            return TIER_MEDIUM;
        }
        return TIER_LOW;
    }

    private static String sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] encoded = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder builder = new StringBuilder(encoded.length * 2);
            for (byte item : encoded) {
                builder.append(String.format("%02x", item));
            }
            return builder.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    @FunctionalInterface
    private interface CharPredicate {
        boolean test(int codePoint);
    }
}
