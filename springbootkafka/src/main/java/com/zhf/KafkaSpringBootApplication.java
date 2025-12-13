package com.zhf;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListeners;
import org.springframework.messaging.handler.annotation.SendTo;

@SpringBootApplication
public class KafkaSpringBootApplication {

    public static void main(String[] args) throws Exception{
        SpringApplication.run(KafkaSpringBootApplication.class, args);
        System.in.read();
    }

    @KafkaListeners(value = @KafkaListener(topics = "topic01"))
    public void receive(ConsumerRecord<String, String> record){
        System.out.println("record:" + record);
    }


    @KafkaListeners(value = @KafkaListener(topics = "topic02"))
    @SendTo("topic03")
    public String receive2(ConsumerRecord<String, String> record){
        System.out.println("record2:" + record);
        return record.value() + ":received";
    }
}
