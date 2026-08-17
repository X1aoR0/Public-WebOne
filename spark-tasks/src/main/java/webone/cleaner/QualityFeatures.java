package webone.cleaner;

import java.io.Serializable;
import java.util.List;

/** 面向预训练候选过滤的可解释质量特征。 */
public record QualityFeatures(
        String mainTextSha256,
        int paragraphCount,
        double avgParagraphLength,
        int linkCount,
        double linkTextRatio,
        double duplicateLineRatio,
        double controlCharRatio,
        double replacementCharRatio,
        double punctuationRatio,
        double cjkRatio,
        double digitRatio,
        double boilerplateScore,
        double qualityScore,
        String qualityTier,
        List<String> qualityReasons
) implements Serializable {
}
