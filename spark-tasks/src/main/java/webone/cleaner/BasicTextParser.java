package webone.cleaner;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;

import java.text.Normalizer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/** 使用 Jsoup 容错 DOM 解析生成 L1 Basic Text。 */
public final class BasicTextParser {
    public static final String PARSER_NAME = "jsoup";
    public static final String PARSER_VERSION = "1.18.3";
    public static final String EXTRACTOR_NAME = "jsoup-density";
    public static final String EXTRACTOR_VERSION = "0.2.0";

    private static final String REMOVED_SELECTOR =
            "script,style,noscript,template,svg,canvas,iframe";
    private static final String PARAGRAPH_SELECTOR =
            "h1,h2,h3,h4,h5,h6,p,li,blockquote,pre,figcaption,dt,dd";
    private static final String MAIN_CANDIDATE_SELECTOR =
            "article,main,section,div,td";
    private static final Pattern HIDDEN_STYLE =
            Pattern.compile("(?:display\\s*:\\s*none|visibility\\s*:\\s*hidden)",
                    Pattern.CASE_INSENSITIVE);
    private static final Pattern CONTROL_CHARACTERS =
            Pattern.compile("[\\x00-\\x08\\x0b\\x0c\\x0e-\\x1f\\x7f]");
    private static final Pattern ZERO_WIDTH =
            Pattern.compile("[\\u200b\\u200c\\u200d\\u2060\\ufeff]");
    private static final Pattern WHITESPACE = Pattern.compile("\\s+");
    private static final Pattern CONTENT_HINT =
            Pattern.compile("(article|content|main|post|entry|正文|新闻|详情|detail)",
                    Pattern.CASE_INSENSITIVE);
    private static final Pattern BOILERPLATE_HINT =
            Pattern.compile("(nav|menu|footer|header|sidebar|comment|related|recommend|share|login|广告|导航|菜单)",
                    Pattern.CASE_INSENSITIVE);
    private static final Set<String> ARTICLE_TYPES = Set.of("article", "news", "blog");

    private BasicTextParser() {
    }

    public static BasicTextDocument parse(byte[] content) {
        //  空正文不抛异常，而是返回一个带 parse_error 的结构
        if (content == null || content.length == 0) {
            return BasicTextDocument.failed(PARSER_NAME, PARSER_VERSION, "empty_body_content");
        }

        try {
            // Jsoup 的 byte[] API 会同时参考 BOM、meta charset 和 UTF-8 fallback。
            // 解析HTML，第二参数null 表示让 Jsoup 自己根据 BOM、meta charset 等判断编码
            // 第三个参数"" 是 base URI
            Document document = Jsoup.parse(
                    new java.io.ByteArrayInputStream(content),
                    null,
                    ""
            );
            // 取 <title> 标签内容
            // 同时 Jsoup 会解码 entity，比如 A &amp; B -> A & B
            String title = normalizeInline(document.title());

            // 删除不该进入正文的节点
            document.select(REMOVED_SELECTOR).remove();
            // 继续删除隐藏节点
            document.select("[hidden], [aria-hidden=true]").remove();
            // 所有带 style 属性的节点，如果里面有：display:none和visibility:hidden 就删除
            for (Element element : document.select("[style]")) {
                if (HIDDEN_STYLE.matcher(element.attr("style")).find()) {
                    element.remove();
                }
            }

            // 开始提取段路
            List<String> paragraphs = extractParagraphs(document);
            if (paragraphs.isEmpty()) {
                String fallback = normalizeInline(
                        document.body() == null ? document.text() : document.body().text()
                );
                if (!fallback.isEmpty()) {
                    paragraphs = List.of(fallback);
                }
            }

            String text = String.join("\n", paragraphs);
            MainContent mainContent = extractMainContent(document, title, paragraphs);
            // 返回的BasicTextDocument 例子如下
            // BasicTextDocument(
            //     bodyFound=true,
            //     title="A & B",
            //     paragraphs=["Hello World"],
            //     text="Hello World",
            //     textLength=11,
            //     parserName="jsoup",
            //     parserVersion="1.18.3",
            //     parseError=null
            // )
            return new BasicTextDocument(
                    true,
                    title,
                    paragraphs,
                    text,
                    text.length(),
                    mainContent.pageType(),
                    mainContent.mainTitle(),
                    mainContent.mainParagraphs(),
                    mainContent.mainText(),
                    mainContent.mainTextLength(),
                    mainContent.mainLinkCount(),
                    mainContent.mainLinkTextLength(),
                    mainContent.extractorName(),
                    mainContent.extractorVersion(),
                    mainContent.extractionScore(),
                    PARSER_NAME,
                    PARSER_VERSION,
                    null
            );
        } catch (Exception exception) {
            return BasicTextDocument.failed(
                    PARSER_NAME,
                    PARSER_VERSION,
                    exception.getClass().getSimpleName() + ": " + exception.getMessage()
            );
        }
    }

    static String normalizeInline(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        // 做 Unicode 兼容规范化
        String normalized = Normalizer.normalize(value, Normalizer.Form.NFKC)
                .replace('\u00a0', ' ');
        // 把 &nbsp; 解析后的不换行空格换成普通空格
        // 删除零宽字符
        normalized = ZERO_WIDTH.matcher(normalized).replaceAll("");
        // 删除不可见控制字符
        normalized = CONTROL_CHARACTERS.matcher(normalized).replaceAll("");
        return WHITESPACE.matcher(normalized).replaceAll(" ").trim();
    }

    private static List<String> extractParagraphs(Element root) {
        List<String> paragraphs = new ArrayList<>();
        String previous = null;
        // 提取“自然文本块”的节点，然后逐个取文本
        Elements nodes = root.select(PARAGRAPH_SELECTOR);
        for (Element node : nodes) {
            String text = normalizeInline(node.text());
            if (text.isEmpty() || text.equals(previous)) {
                continue;
            }
            paragraphs.add(text);
            previous = text;
        }
        return List.copyOf(paragraphs);
    }

    private static MainContent extractMainContent(
            Document document,
            String title,
            List<String> fallbackParagraphs
    ) {
        Element best = null;
        double bestScore = 0.0;
        // 先找候选的主体节点，比如article、main啥的
        for (Element candidate : document.select(MAIN_CANDIDATE_SELECTOR)) {
            // 对候选节点进行评分
            CandidateScore score = scoreCandidate(candidate);
            // 找到最优节点作为主体容器
            if (score.score() > bestScore) {
                bestScore = score.score();
                best = candidate;
            }
        }

        List<String> mainParagraphs = best == null
                ? fallbackParagraphs
                : extractParagraphs(best);
        // fallback回paragraphs
        if (mainParagraphs.isEmpty()) {
            mainParagraphs = fallbackParagraphs;
        }

        // 页面类型分类
        String mainText = String.join("\n", mainParagraphs);
        String pageType = classifyPage(document, mainParagraphs, best, bestScore);
        LinkStats linkStats = linkStats(best);
        return new MainContent(
                pageType,
                title,
                List.copyOf(mainParagraphs),
                mainText,
                mainText.length(),
                linkStats.count(),
                linkStats.textLength(),
                roundScore(bestScore),
                EXTRACTOR_NAME,
                EXTRACTOR_VERSION
        );
    }

    private static CandidateScore scoreCandidate(Element element) {
        // 先提取段落
        List<String> paragraphs = extractParagraphs(element);
        String text = normalizeInline(element.text());
        int textLength = text.length();
        // 段落太短，直接0分
        if (textLength < 80 || paragraphs.isEmpty()) {
            return new CandidateScore(0.0);
        }

        int linkTextLength = 0;
        for (Element link : element.select("a")) {
            linkTextLength += normalizeInline(link.text()).length();
        }
        // 导航和列表页通常链接密度更高，正文文章的链接密度相对更低。
        double linkDensity = textLength == 0 ? 1.0 : (double) linkTextLength / textLength;
        String signature = (element.tagName() + " " + element.id() + " " + element.className()).trim();

        double score = textLength
                + paragraphs.size() * 80.0
                - linkDensity * textLength * 1.5;
        // 根据内容提示词加权。
        if (CONTENT_HINT.matcher(signature).find()) {
            score *= 1.35;
        }
        if (BOILERPLATE_HINT.matcher(signature).find()) {
            score *= 0.45;
        }
        if ("article".equalsIgnoreCase(element.tagName()) || "main".equalsIgnoreCase(element.tagName())) {
            score *= 1.25;
        }
        return new CandidateScore(Math.max(score, 0.0));
    }

    private static String classifyPage(
            Document document,
            List<String> mainParagraphs,
            Element best,
            double score
    ) {
        String ogType = normalizeInline(selectMeta(document, "meta[property=og:type]", "content")).toLowerCase();
        if (ARTICLE_TYPES.contains(ogType)) {
            return "article";
        }
        int linkCount = best == null ? document.select("a[href]").size() : best.select("a[href]").size();
        int paragraphCount = mainParagraphs.size();
        int textLength = mainParagraphs.stream().mapToInt(String::length).sum();
        long linkTextLength = linkStats(best == null ? document : best).textLength();
        double linkTextRatio = textLength == 0 ? 0.0 : (double) linkTextLength / textLength;
        if (linkCount >= 20 && linkTextRatio > 0.35) {
            return "list";
        }
        if (paragraphCount >= 3 && textLength >= 600 && score >= 600) {
            return "article";
        }
        if (linkCount >= 40 && paragraphCount < 8) {
            return "list";
        }
        if (best != null && ("main".equalsIgnoreCase(best.tagName()) || "article".equalsIgnoreCase(best.tagName()))) {
            return "document";
        }
        return "other";
    }

    private static LinkStats linkStats(Element root) {
        if (root == null) {
            return new LinkStats(0, 0);
        }
        int count = 0;
        long textLength = 0;
        for (Element link : root.select("a[href]")) {
            count++;
            textLength += normalizeInline(link.text()).length();
        }
        return new LinkStats(count, textLength);
    }

    private static String selectMeta(Document document, String selector, String attribute) {
        Element element = document.selectFirst(selector);
        return element == null ? "" : element.attr(attribute);
    }

    private static double roundScore(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private record CandidateScore(double score) {
    }

    private record MainContent(
            String pageType,
            String mainTitle,
            List<String> mainParagraphs,
            String mainText,
            long mainTextLength,
            int mainLinkCount,
            long mainLinkTextLength,
            double extractionScore,
            String extractorName,
            String extractorVersion
    ) {
    }

    private record LinkStats(int count, long textLength) {
    }
}
