package ru.mai.bigdata.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.mai.bigdata.flink.model.StarRecord;

/**
 * Streaming-трансформация: JSON-сообщение из Kafka -> {@link StarRecord}
 * (строки измерений + строка факта). Некорректные сообщения не роняют джобу,
 * а уходят в side output {@link #INVALID}.
 */
public class JsonToStarRecord extends ProcessFunction<String, StarRecord> {

    public static final OutputTag<String> INVALID = new OutputTag<>("invalid-messages") {
    };

    private static final Logger LOG = LoggerFactory.getLogger(JsonToStarRecord.class);

    private transient Counter parsed;
    private transient Counter invalid;

    @Override
    public void open(Configuration parameters) {
        parsed = getRuntimeContext().getMetricGroup().counter("messagesParsed");
        invalid = getRuntimeContext().getMetricGroup().counter("messagesInvalid");
    }

    @Override
    public void processElement(String json, Context ctx, Collector<StarRecord> out) {
        try {
            out.collect(StarRecordParser.parse(json));
            parsed.inc();
        } catch (IllegalArgumentException e) {
            invalid.inc();
            LOG.warn("Skipping invalid message: {}", e.getMessage());
            ctx.output(INVALID, e.getMessage() + " | " + abbreviate(json));
        }
    }

    private static String abbreviate(String s) {
        if (s == null) {
            return "null";
        }
        return s.length() <= 300 ? s : s.substring(0, 300) + "...";
    }
}
