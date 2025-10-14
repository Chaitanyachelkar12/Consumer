package com.example.consumer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootApplication
@EnableKafka
public class ConsumerApplication {

	public static void main(String[] args) {
		SpringApplication.run(ConsumerApplication.class, args);
	}

	private static final String TOPIC = "Test";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(topics = TOPIC)
    public void consume(String message) throws InterruptedException {
            System.out.println(" Consumer received: " + message);
            Thread.sleep(4000);
            String processedMessage = message + " | processed by Consumer";
            kafkaTemplate.send(TOPIC, processedMessage);
            System.out.println(" Consumer sent back to same topic");
            Thread.sleep(4000);


    }

}
