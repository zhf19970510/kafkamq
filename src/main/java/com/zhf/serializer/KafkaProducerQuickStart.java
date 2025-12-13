package com.zhf.serializer;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Date;
import java.util.Properties;

public class KafkaProducerQuickStart {

    public static void main(String[] args) {
        // 1. 创建kafkaProducer
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "CentOSA:9092,CentOSB:9092,CentOSC:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, UserDefineSerializer.class.getName());


        KafkaProducer<String, User> producer = new KafkaProducer<String, User>(props);


        for (int i = 0; i < 10; i++) {
            ProducerRecord<String, User> record = new ProducerRecord<>("topic02", "key" + i, new User(i,  "user" + i, new Date()));
            // 发送消息
            producer.send(record);
        }

        // 关闭生产者
        producer.close();
    }
}
