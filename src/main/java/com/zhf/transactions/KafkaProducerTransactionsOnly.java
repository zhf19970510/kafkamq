package com.zhf.transactions;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.UUID;

public class KafkaProducerTransactionsOnly {

    public static void main(String[] args) {
        // 1. 创建kafkaProducer

        KafkaProducer<String, String> producer = buildKafkaProducer();

        // 初始化事务
        producer.initTransactions();

        try {
            // 开启事务
            producer.beginTransaction();
            for (int i = 0; i < 10; i++) {

                if (i == 8) {
                    throw new RuntimeException("出现了异常");
                }

                ProducerRecord<String, String> record = new ProducerRecord<>("topic01", "key" + i, "value" + i);
                // 发送消息
                producer.send(record);
                producer.flush();
            }
            // 提交事务
            producer.commitTransaction();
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
}
