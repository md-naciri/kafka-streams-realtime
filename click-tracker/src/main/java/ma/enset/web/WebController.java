package ma.enset.web;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;

import java.util.concurrent.ThreadLocalRandom;

@Controller
public class WebController {
    
    private static final String CLICKS_TOPIC = "clicks";
    private static final String[] USER_IDS = {"user1", "user2", "user3", "user4", "user5"};
    
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    
    @GetMapping("/")
    public String index() {
        return "index";
    }
    
    @PostMapping("/click")
    public String handleClick(Model model) {
        String userId = generateRandomUserId();
        kafkaTemplate.send(CLICKS_TOPIC, userId, "click");
        
        model.addAttribute("message", "Click enregistré pour l'utilisateur: " + userId);
        return "index";
    }
    
    private String generateRandomUserId() {
        int index = ThreadLocalRandom.current().nextInt(USER_IDS.length);
        return USER_IDS[index];
    }
}