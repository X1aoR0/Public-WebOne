package webone.cleaner;

import java.util.List;

/** Cleaner 输出表的稳定字段顺序。 */
public final class CleanerColumns {
    public static final List<String> CLEAN = List.of(
            "url",
            "final_url",
            "url_hash",
            "domain",
            "status_code",
            "content_type",
            "body_path",
            "body_sha256",
            "body_bytes",
            "title",
            "paragraphs",
            "text",
            "text_length",
            "page_type",
            "main_title",
            "main_paragraphs",
            "main_text",
            "main_text_length",
            "extractor_name",
            "extractor_version",
            "extraction_score",
            "main_text_sha256",
            "paragraph_count",
            "avg_paragraph_length",
            "link_count",
            "link_text_ratio",
            "duplicate_line_ratio",
            "control_char_ratio",
            "replacement_char_ratio",
            "punctuation_ratio",
            "cjk_ratio",
            "digit_ratio",
            "boilerplate_score",
            "quality_score",
            "quality_tier",
            "quality_reasons",
            "parser_name",
            "parser_version",
            "parse_error",
            "links",
            "fetched_at",
            "fetched_date"
    );

    public static final List<String> REJECTED = List.of(
            "url",
            "final_url",
            "url_hash",
            "domain",
            "status_code",
            "content_type",
            "body_path",
            "body_sha256",
            "body_bytes",
            "body_found",
            "text_length",
            "parser_name",
            "parser_version",
            "parse_error",
            "error_type",
            "reject_reason",
            "fetched_at",
            "fetched_date"
    );

    private CleanerColumns() {
    }
}
