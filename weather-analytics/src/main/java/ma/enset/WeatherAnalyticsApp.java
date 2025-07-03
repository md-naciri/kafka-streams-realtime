package ma.enset;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;

import java.util.Properties;

public class WeatherAnalyticsApp {
    
    private static final String INPUT_TOPIC = "weather-data";
    private static final String OUTPUT_TOPIC = "station-averages";
    private static final double TEMP_THRESHOLD = 30.0;
    
    public static void main(String[] args) {
        Properties config = buildStreamConfig();
        
        StreamsBuilder builder = new StreamsBuilder();
        buildTopology(builder);
        
        KafkaStreams streams = new KafkaStreams(builder.build(), config);
        
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
    
    private static Properties buildStreamConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "weather-analytics-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }
    
    private static void buildTopology(StreamsBuilder builder) {
        KStream<String, String> weatherStream = builder.stream(INPUT_TOPIC);
        
        KStream<String, String> filteredStream = weatherStream
            .filter((key, value) -> isValidRecord(value) && isHighTemperature(value))
            .peek((key, value) -> System.out.println("Filtered record: " + value));
        
        KStream<String, String> convertedStream = filteredStream
            .mapValues(WeatherAnalyticsApp::convertToFahrenheit)
            .peek((key, value) -> System.out.println("Converted to Fahrenheit: " + value));
        
        KGroupedStream<String, String> groupedStream = convertedStream
            .map((key, value) -> KeyValue.pair(extractStation(value), value))
            .groupByKey();
        
        KTable<String, String> aggregatedTable = groupedStream
            .aggregate(
                () -> "0.0,0.0,0",
                (station, reading, aggregate) -> calculateRunningAverage(reading, aggregate),
                Materialized.with(Serdes.String(), Serdes.String())
            );
        
        aggregatedTable.toStream()
            .mapValues(WeatherAnalyticsApp::formatResult)
            .peek((station, result) -> System.out.println("Station: " + station + " => " + result))
            .to(OUTPUT_TOPIC);
    }
    
    private static boolean isValidRecord(String value) {
        try {
            String[] parts = value.split(",");
            return parts.length == 3 && Double.parseDouble(parts[1]) > 0;
        } catch (Exception e) {
            return false;
        }
    }
    
    private static boolean isHighTemperature(String value) {
        try {
            String[] parts = value.split(",");
            return Double.parseDouble(parts[1]) > TEMP_THRESHOLD;
        } catch (Exception e) {
            return false;
        }
    }
    
    private static String convertToFahrenheit(String value) {
        String[] parts = value.split(",");
        double celsius = Double.parseDouble(parts[1]);
        double fahrenheit = (celsius * 9.0 / 5.0) + 32.0;
        return parts[0] + "," + fahrenheit + "," + parts[2];
    }
    
    private static String extractStation(String value) {
        return value.split(",")[0];
    }
    
    private static String calculateRunningAverage(String reading, String aggregate) {
        String[] readingParts = reading.split(",");
        String[] aggregateParts = aggregate.split(",");
        
        double tempSum = Double.parseDouble(aggregateParts[0]) + Double.parseDouble(readingParts[1]);
        double humiditySum = Double.parseDouble(aggregateParts[1]) + Double.parseDouble(readingParts[2]);
        int count = Integer.parseInt(aggregateParts[2]) + 1;
        
        return tempSum + "," + humiditySum + "," + count;
    }
    
    private static String formatResult(String aggregate) {
        String[] parts = aggregate.split(",");
        double avgTemp = Double.parseDouble(parts[0]) / Integer.parseInt(parts[2]);
        double avgHumidity = Double.parseDouble(parts[1]) / Integer.parseInt(parts[2]);
        
        return String.format("Température Moyenne = %.2f°F, Humidité Moyenne = %.2f%%", 
                           avgTemp, avgHumidity);
    }
}