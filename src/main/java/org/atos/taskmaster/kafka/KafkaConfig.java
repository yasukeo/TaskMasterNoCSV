package org.atos.taskmaster.kafka;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.atos.taskmaster.dto.PartitionTask;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration Kafka pour le TaskMaster
 * Définit les beans nécessaires pour l'envoi de messages vers Kafka
 */
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * Configuration du Producer Factory pour les PartitionTask
     */
    @Bean
    public ProducerFactory<String, PartitionTask> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();

        // Serveur Kafka
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Sérialiseurs
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Configuration de fiabilité
        configProps.put(ProducerConfig.ACKS_CONFIG, "all"); // Attendre confirmation de tous les replicas
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3); // 3 tentatives en cas d'échec
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // Éviter les doublons

        // Configuration de performance
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384); // Taille batch 16KB
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 5); // Attendre 5ms pour grouper les messages
        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432); // Buffer 32MB

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * KafkaTemplate pour envoyer les PartitionTask
     */
    @Bean
    public KafkaTemplate<String, PartitionTask> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
