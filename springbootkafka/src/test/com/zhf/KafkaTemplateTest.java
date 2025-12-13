package com.zhf;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.junit4.SpringRunner;

@SpringBootTest(classes = KafkaSpringBootApplication.class)
@RunWith(SpringRunner.class)
public class KafkaTemplateTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    // 如果配置文件中没有指定spring.kafka.producer.transaction-id-prefix，可以这么写，以非事务方式运行
    @Test
    public void send() {
//        kafkaTemplate.send("topic01", "hello kafka");
        kafkaTemplate.send(new ProducerRecord<>("topic01", "002", "hello kafka2"));
    }

    // 如果配置文件中指定了spring.kafka.producer.transaction-id-prefix，必须以事务方式运行
    @Test
    public void send2() {
//        kafkaTemplate.send("topic01", "hello kafka");
        kafkaTemplate.executeInTransaction(new KafkaOperations.OperationsCallback<String, String, Object>() {
            @Override
            public Object doInOperations(KafkaOperations<String, String> kafkaOperations) {
                kafkaOperations.send(new ProducerRecord<>("topic01", "002", "hello kafka2"));
                return null;
            }
        });
    }
}
