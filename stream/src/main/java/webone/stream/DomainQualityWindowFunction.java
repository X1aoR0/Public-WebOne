package webone.stream;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * 把同一个 domain 的窗口事实转换成带连续窗口状态的 Shadow Feedback JSON。
 */
public final class DomainQualityWindowFunction
        extends ProcessWindowFunction<CrawlResultEvent, String, String, TimeWindow> {
    private final long windowSeconds;
    private transient ValueState<DomainFeedbackPolicy.FeedbackState> feedbackState;

    public DomainQualityWindowFunction(long windowSeconds) {
        this.windowSeconds = windowSeconds;
    }

    @Override
    public void open(Configuration parameters) {
        feedbackState = getRuntimeContext().getState(
                new ValueStateDescriptor<>(
                        "domain-feedback-state",
                        DomainFeedbackPolicy.FeedbackState.class
                )
        );
    }

    @Override
    public void process(
            String domain,
            Context context,
            Iterable<CrawlResultEvent> events,
            Collector<String> out
    ) throws Exception {
        DomainQualityAggregate aggregate = aggregate(domain, context.window().getStart(), context.window().getEnd(), events);
        if (aggregate.getTotalCount() > 0) {
            DomainFeedbackPolicy.FeedbackState previousState = feedbackState.value();
            if (!isNewerWindow(aggregate, previousState)) {
                return;
            }
            DomainFeedbackPolicy.Evaluation evaluation = evaluate(
                    aggregate,
                    previousState
            );

            feedbackState.update(evaluation.nextState());
            out.collect(evaluation.feedback().toJson());
        }
    }

    DomainFeedbackPolicy.Evaluation evaluate(
            DomainQualityAggregate aggregate,
            DomainFeedbackPolicy.FeedbackState previousState
    ) {
        return DomainFeedbackPolicy.evaluate(aggregate, previousState);
    }

    boolean isNewerWindow(
            DomainQualityAggregate aggregate,
            DomainFeedbackPolicy.FeedbackState previousState
    ) {
        return previousState == null || aggregate.getWindowEnd() > previousState.sourceWindowEndMs();
    }

    DomainQualityAggregate aggregate(
            String domain,
            long windowStart,
            long windowEnd,
            Iterable<CrawlResultEvent> events
    ) {
        DomainQualityAggregate aggregate = new DomainQualityAggregate(
                domain,
                windowSeconds,
                windowStart,
                windowEnd
        );
        for (CrawlResultEvent event : events) {
            aggregate.add(event);
        }
        return aggregate;
    }
}
