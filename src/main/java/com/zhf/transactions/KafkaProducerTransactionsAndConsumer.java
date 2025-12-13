package com.zhf.transactions;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

public class KafkaProducerTransactionsAndConsumer {

    public static void main(String[] args) {
        KafkaConsumer<String, String> consumer = buildKafkaConsumer("g1");

        // 1. 创建kafkaProducer
        KafkaProducer<String, String> producer = buildKafkaProducer();

        // 初始化事务
        producer.initTransactions();

        try {
            // 开启事务
            producer.beginTransaction();

            consumer.subscribe(Arrays.asList("topic01"));

            while (true) {
                ConsumerRecords<String, String> consumerRecords = consumer.poll(Duration.ofSeconds(1));
                if(!consumerRecords.isEmpty()) {
                    Iterator<ConsumerRecord<String, String>> recordIterator = consumerRecords.iterator();

                    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                    // 开启事务控制
                    producer.beginTransaction();
                    try {
                        // 迭代数据，进行业务处理
                        while (recordIterator.hasNext()) {
                            ConsumerRecord<String, String> record = recordIterator.next();
                            offsets.put(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1));

                            ProducerRecord<String, String> pRecord = new ProducerRecord<>("topic02", record.key(), record.value() + "ZHF ONLINE");
                            producer.send(pRecord);
                        }

                        // 提交事务，提交消费者的偏移量
                        producer.sendOffsetsToTransaction(offsets, "g1");
                        // 提交事务，提交生产者的偏移量
                        producer.commitTransaction();
                    } catch (Exception e) {
                        System.err.println("错误了~" + e.getMessage());
                        // 终止事务
                         producer.abortTransaction();
                    }
                }
            }
            
        } catch (Exception e) {
            System.err.println("出现错误了~" + e.getMessage());
            // 回滚事务
            producer.abortTransaction();
        } finally {
            // 关闭生产者
            producer.close();
        }
    }

    public static KafkaProducer<String, String> buildKafkaProducer() {
        // 1. 创建kafkaProducer
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "CentOSA:9092,CentOSB:9092,CentOSC:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 必须配置事务ID, 必须是唯一的
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "transaction-id" + UUID.randomUUID().toString());

        // 配置kafka批处理大小
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 1024);
        // 等待5ms，如果batch中的数据不足 1024 大小，等了5ms后，就会把数据发送出去
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        // 配置kafka的重试机制和幂等属性
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);

        return new KafkaProducer<>(props);
    }


    public static KafkaConsumer<String, String> buildKafkaConsumer(String groupId) {
        // 1. 创建kafkaProducer
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "CentOSA:9092,CentOSB:9092,CentOSC:9092");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        // 设置消费者的消费隔离级别：read_committed
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        // 必须关闭消费者的自动提交功能
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        return new KafkaConsumer<String, String>(props);

    }
}
