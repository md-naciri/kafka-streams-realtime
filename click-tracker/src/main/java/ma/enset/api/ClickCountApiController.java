package ma.enset.api;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@RequestMapping("/clicks")
public class ClickCountApiController {
    
    private final Map<String, Long> userClickCounts = new ConcurrentHashMap<>();
    
    @KafkaListener(topics = "click-counts", groupId = "click-tracker-group")
    public void consumeClickCounts(ConsumerRecord<String, Long> record) {
        String userId = record.key();
        Long count = record.value();
        
        userClickCounts.put(userId, count);
        System.out.printf("Utilisateur %s: %d clics%n", userId, count);
    }
    
    @GetMapping("/count")
    public Map<String, Long> getAllClickCounts() {
        return userClickCounts;
    }
    
    @GetMapping("/count/{userId}")
    public Long getUserClickCount(@PathVariable String userId) {
        return userClickCounts.getOrDefault(userId, 0L);
    }
}