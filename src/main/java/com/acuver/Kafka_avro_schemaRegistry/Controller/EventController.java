package com.acuver.Kafka_avro_schemaRegistry.Controller;

import com.acuver.Kafka_avro_schemaRegistry.Producer.OrderProducer;
import com.acuver.avro.OrderCreatedEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {

    @Autowired
    private OrderProducer producer;

    @PostMapping("/events")
    public String sendMessage(@RequestBody OrderCreatedEvent orderCreatedEvent) {
        producer.send(orderCreatedEvent);
        return "message published !";
    }

}
