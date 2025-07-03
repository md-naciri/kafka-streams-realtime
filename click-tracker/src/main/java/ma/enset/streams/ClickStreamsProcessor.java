package ma.enset.streams;

import jakarta.annotation.PostConstruct;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.stereotype.Component;

import java.util.Properties;

@Component
public class ClickStreamsProcessor {
    
    private static final String INPUT_TOPIC = "clicks";
    private static final String OUTPUT_TOPIC = "click-counts";
    private static final String APPLICATION_ID = "click-streams-processor";
    
    @PostConstruct
    public void initializeStreams() {
        Properties config = createStreamConfig();
        
        StreamsBuilder builder = new StreamsBuilder();
        buildClickProcessingTopology(builder);
        
        KafkaStreams streams = new KafkaStreams(builder.build(), config);
        
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
    
    private Properties createStreamConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        return props;
    }
    
    private void buildClickProcessingTopology(StreamsBuilder builder) {
        KStream<String, String> clickStream = builder.stream(INPUT_TOPIC);
        
        KTable<String, Long> clickCounts = clickStream
            .peek((userId, action) -> System.out.println("Clic reçu de: " + userId))
            .groupByKey()
            .count();
        
        clickCounts.toStream()
            .peek((userId, count) -> System.out.println("Compteur mis à jour - " + userId + ": " + count))
            .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.Long()));
    }
}