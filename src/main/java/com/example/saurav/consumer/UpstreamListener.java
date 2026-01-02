package com.example.saurav.consumer;

import com.example.saurav.service.BusinessProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class UpstreamListener {

    private static final Logger log = LoggerFactory.getLogger(UpstreamListener.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final BusinessProcessor businessProcessor;

    private final String upstreamTopic;
    private final String downstreamTopic;

    public UpstreamListener(KafkaTemplate<String, String> kafkaTemplate,
                            BusinessProcessor businessProcessor,
                            @Value("${app.topics.upstream}") String upstreamTopic,
                            @Value("${app.topics.downstream}") String downstreamTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.businessProcessor = businessProcessor;
        this.upstreamTopic = upstreamTopic;
        this.downstreamTopic = downstreamTopic;
    }

    @KafkaListener(topics = "${app.topics.upstream}", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(ConsumerRecord<String, String> record,
                          Acknowledgment ack) {

        log.info("Received from {} partition={} offset={} key={} value={}",
                upstreamTopic, record.partition(), record.offset(), record.key(), record.value());

        try {
            // 1) Start a Kafka transaction (Spring manages begin/commit/abort)
            kafkaTemplate.executeInTransaction(kt -> {

                // 2) Business processing (could throw)
                String outputValue = businessProcessor.process(record.value());

                // 3) Publish to downstream topic inside the Kafka transaction
                //    If this send fails or times out, the transaction will be aborted.
                kt.send(downstreamTopic, record.key(), outputValue);

                log.info("Produced to {} key={} value={}", downstreamTopic, record.key(), outputValue);

                // return value doesn't matter; required by the lambda signature
                return true;
            });

            // 4) ONLY after the tx committed successfully:
            //    commit the offset for the upstream record.
            ack.acknowledge();
            log.info("Acked upstream offset (commit). offset={} partition={}", record.offset(), record.partition());

        } catch (Exception ex) {
            // If we reach here:
            // - The Kafka transaction did NOT commit (it aborted)
            // - We did NOT ack offsets
            // So Kafka will redeliver this record later (retry semantics).
            log.error("Failed processing. Transaction aborted. Offset NOT acked. Will retry. error={}", ex.getMessage(), ex);

            // Rethrow so your container error handler / retries / DLT policies can apply.
            throw ex;
        }
    }
}
