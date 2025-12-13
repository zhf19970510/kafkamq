package com.zhf.dml;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.KafkaAdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

// 必须将CentOSA、CentOSB、CentOSC的hostname设置为对应的IP地址
public class KafkaTopicDML {

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        // 1. 创建kafkaAdminClient

        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "CentOSA:9092,CentOSB:9092,CentOSC:9092");

        KafkaAdminClient adminClient = (KafkaAdminClient) KafkaAdminClient.create(properties);

        // 创建topic信息，该方法默认是异步的，
//        CreateTopicsResult createTopicsResult = adminClient.createTopics(Collections.singletonList(new NewTopic("topic02", 3, (short) 3)));

        // 加了下面这行代码，就从异步改为同步了
//        createTopicsResult.all().get();

        // 查看topic列表
        ListTopicsResult topicsResult = adminClient.listTopics();
        Set<String> names = topicsResult.names().get();
        for (String name : names) {
            System.out.println(name);
        }

        // 删除topic
//        adminClient.deleteTopics(Arrays.asList("topic02"));

        // 查看topic详细信息
        DescribeTopicsResult describe = adminClient.describeTopics(Arrays.asList("topic01"));
        Map<String, TopicDescription> topicDescribeMap = describe.all().get();
        for (Map.Entry<String, TopicDescription> entry : topicDescribeMap.entrySet()) {
            System.out.println(entry.getKey() + "\t" + entry.getValue());
        }

        // 关闭AdminClient
        adminClient.close();
    }
}
