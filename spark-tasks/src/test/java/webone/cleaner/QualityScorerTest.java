package webone.cleaner;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class QualityScorerTest {
    @Test
    void scoresStructuredArticleAsHighQuality() {
        QualityFeatures features = QualityScorer.score(
                """
                        这是一段结构完整的正文，用于验证质量评分器能够识别较好的预训练候选文本。
                        第二段继续提供自然语言内容，避免只有导航、链接或者模板化页脚信息。它描述了数据清洗、质量评估、段落结构和候选样本筛选之间的关系。
                        第三段包含更多解释性文本，使文章具备足够长度和段落结构。这里继续补充有关预训练材料的判断依据，包括正文完整性、重复度、乱码率和站点内容价值。
                        第四段说明这类文本不是登录页、目录页或者页脚，而是包含连续语义和自然语言表达的正文材料。评分器应该把它看作较好的候选。
                        第五段继续扩展正文长度，使样本超过短文本阈值，同时保持段落自然，不依赖大量链接和模板词汇来撑开页面体积。
                        第六段继续描述如何把网页正文转换成训练材料，包括去除模板、保留自然段、降低重复和排除乱码。这样的内容具备连续语义。
                        第七段补充说明质量特征的用途，它们可以帮助离线任务识别高价值页面，也可以把站点层面的质量信号反馈给后续采集调度。
                        第八段强调文本应该有足够信息量，既不是短提示，也不是站点导航，而是可以被语言模型学习的自然语言材料。
                        """,
                List.of(
                        "这是一段结构完整的正文，用于验证质量评分器能够识别较好的预训练候选文本。",
                        "第二段继续提供自然语言内容，避免只有导航、链接或者模板化页脚信息。它描述了数据清洗、质量评估、段落结构和候选样本筛选之间的关系。",
                        "第三段包含更多解释性文本，使文章具备足够长度和段落结构。这里继续补充有关预训练材料的判断依据，包括正文完整性、重复度、乱码率和站点内容价值。",
                        "第四段说明这类文本不是登录页、目录页或者页脚，而是包含连续语义和自然语言表达的正文材料。评分器应该把它看作较好的候选。",
                        "第五段继续扩展正文长度，使样本超过短文本阈值，同时保持段落自然，不依赖大量链接和模板词汇来撑开页面体积。",
                        "第六段继续描述如何把网页正文转换成训练材料，包括去除模板、保留自然段、降低重复和排除乱码。这样的内容具备连续语义。",
                        "第七段补充说明质量特征的用途，它们可以帮助离线任务识别高价值页面，也可以把站点层面的质量信号反馈给后续采集调度。",
                        "第八段强调文本应该有足够信息量，既不是短提示，也不是站点导航，而是可以被语言模型学习的自然语言材料。"
                ),
                1,
                4,
                "article"
        );

        assertEquals(QualityScorer.TIER_HIGH, features.qualityTier());
        assertEquals(8, features.paragraphCount());
        assertTrue(features.qualityScore() >= 0.78);
        assertEquals(64, features.mainTextSha256().length());
    }

    @Test
    void penalizesShortNavigationLikeText() {
        QualityFeatures features = QualityScorer.score(
                "首页 登录 注册 版权所有 技术支持 备案",
                List.of("首页 登录 注册 版权所有 技术支持 备案"),
                3,
                8,
                "list"
        );

        assertEquals(QualityScorer.TIER_LOW, features.qualityTier());
        assertTrue(features.qualityReasons().contains("short_main_text"));
        assertTrue(features.qualityReasons().contains("few_paragraphs"));
        assertTrue(features.qualityReasons().contains("list_page"));
        assertTrue(features.qualityScore() < 0.5);
    }

    @Test
    void usesAnchorTextLengthInsteadOfOutboundUrlLength() {
        QualityFeatures features = QualityScorer.score(
                "This article body contains enough meaningful prose to verify that a very long outbound URL "
                        + "does not count as visible anchor text in the quality score.",
                List.of(
                        "This article body contains enough meaningful prose to verify that a very long outbound URL "
                                + "does not count as visible anchor text in the quality score."
                ),
                1,
                4,
                "article"
        );

        assertEquals(1, features.linkCount());
        assertTrue(features.linkTextRatio() < 0.1);
        assertFalse(features.qualityReasons().contains("high_link_text_ratio"));
    }
}
