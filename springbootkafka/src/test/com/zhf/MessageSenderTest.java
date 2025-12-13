package com.zhf;

import com.zhf.service.IMessageSender;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.junit4.SpringRunner;

@SpringBootTest(classes = KafkaSpringBootApplication.class)
@RunWith(SpringRunner.class)
public class MessageSenderTest {

    @Autowired
    private IMessageSender messageSender;

    @Test
    public void sendMessage() {
        messageSender.sendMessage("topic01", "001", "hello kafka");
    }
}
