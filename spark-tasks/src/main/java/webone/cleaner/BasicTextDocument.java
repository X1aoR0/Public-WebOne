package webone.cleaner;

import java.io.Serializable;
import java.util.List;

/** L1 Basic Text 的单页 DOM 解析结果。 */
public record BasicTextDocument(
        boolean bodyFound,
        String title,
        List<String> paragraphs,
        String text,
        long textLength,
        String pageType,
        String mainTitle,
        List<String> mainParagraphs,
        String mainText,
        long mainTextLength,
        int mainLinkCount,
        long mainLinkTextLength,
        String extractorName,
        String extractorVersion,
        double extractionScore,
        String parserName,
        String parserVersion,
        String parseError
) implements Serializable {
    public static BasicTextDocument missingBody(String parserName, String parserVersion) {
        return new BasicTextDocument(
                false,
                "",
                List.of(),
                "",
                0,
                "other",
                "",
                List.of(),
                "",
                0,
                0,
                0,
                "",
                "",
                0.0,
                parserName,
                parserVersion,
                null
        );
    }

    public static BasicTextDocument failed(String parserName, String parserVersion, String error) {
        return new BasicTextDocument(
                true,
                "",
                List.of(),
                "",
                0,
                "other",
                "",
                List.of(),
                "",
                0,
                0,
                0,
                "",
                "",
                0.0,
                parserName,
                parserVersion,
                error
        );
    }
}
