package com.acuver.Kafka_avro_schemaRegistry.Consumer;

import com.acuver.avro.OrderCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;


@Service
@Slf4j
public class OrderConsumer {

    @KafkaListener(topics = "${topic.name}")
    public void read(ConsumerRecord<String, OrderCreatedEvent> consumerRecord) {
        String key = consumerRecord.key();
        OrderCreatedEvent orderCreatedEvent = consumerRecord.value();
        log.info("Avro message received for key : " + key + " value : " + orderCreatedEvent.toString());

    }

}
