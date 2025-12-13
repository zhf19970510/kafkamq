package com.zhf.serializer;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Properties;

public class KafkaConsumerQuickStart_1 {

    public static void main(String[] args) {
        // 1. 创建kafkaProducer
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "CentOSA:9092,CentOSB:9092,CentOSC:9092");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, UserDefineDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "g1");

        KafkaConsumer<String, User> consumer = new KafkaConsumer<String, User>(props);

        // 2. 订阅相关的Topic
//        consumer.subscribe(Pattern.compile("^topic.*"));
        consumer.subscribe(Arrays.asList("topic02"));

        while (true) {
            ConsumerRecords<String, User> consumerRecords = consumer.poll(Duration.ofSeconds(1));
            // 从队列中取到了数据
            if (!consumerRecords.isEmpty()) {
                Iterator<ConsumerRecord<String, User>> recordIterator = consumerRecords.iterator();
                while (recordIterator.hasNext()) {
                    // 获取一个消费消息
                    ConsumerRecord<String, User> record = recordIterator.next();

                    String topic = record.topic();
                    int partition = record.partition();
                    long offset = record.offset();

                    String key = record.key();
                    User value = record.value();

                    System.out.println(topic + "\t" + partition + "\t" + offset + "\t" + key + "\t" + value);

                    long timestamp = record.timestamp();
                }
            }
        }
    }
}
