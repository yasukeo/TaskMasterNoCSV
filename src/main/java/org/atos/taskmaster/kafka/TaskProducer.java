package org.atos.taskmaster.kafka;

import org.atos.taskmaster.dto.PartitionTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Service responsable de l'envoi des tâches de partition vers Kafka
 * pour que les Workers les consomment
 */
@Service
public class TaskProducer {

    private static final Logger logger = LoggerFactory.getLogger(TaskProducer.class);

    @Autowired
    private KafkaTemplate<String, PartitionTask> kafkaTemplate;

    @Value("${app.kafka.topic.partition-tasks:partition-tasks}")
    private String partitionTasksTopic;

    /**
     * Envoie une liste de tâches de partition vers Kafka
     *
     * @param partitionTasks Liste des tâches à envoyer
     * @param jobExecutionId ID du job pour grouper les tâches
     */
    public void sendPartitionTasks(List<PartitionTask> partitionTasks, String jobExecutionId) {
        logger.info("=== ENVOI DE {} TÂCHES VERS KAFKA ===", partitionTasks.size());
        logger.info("Job ID: {}, Topic: {}", jobExecutionId, partitionTasksTopic);

        int successCount = 0;
        int errorCount = 0;

        for (PartitionTask task : partitionTasks) {
            try {
                // Clé = jobId + partitionId pour assurer l'ordre et la répartition
                String key = jobExecutionId + "-" + task.getPartitionId();

                logger.debug("Envoi tâche: {} vers topic: {} avec clé: {}", task, partitionTasksTopic, key);

                // Envoi asynchrone vers Kafka
                CompletableFuture<SendResult<String, PartitionTask>> future =
                    kafkaTemplate.send(partitionTasksTopic, key, task);

                // Callback pour tracer les succès/échecs
                future.whenComplete((result, ex) -> {
                    if (ex == null) {
                        logger.debug("Tâche envoyée avec succès: partition={}, offset={}",
                                   task.getPartitionId(), result.getRecordMetadata().offset());
                    } else {
                        logger.error("Échec envoi tâche partition={}: {}",
                                   task.getPartitionId(), ex.getMessage(), ex);
                    }
                });

                successCount++;

            } catch (Exception e) {
                logger.error("Erreur lors de l'envoi de la tâche partition={}: {}",
                           task.getPartitionId(), e.getMessage(), e);
                errorCount++;
            }
        }

        logger.info("RÉSULTAT ENVOI: {} succès, {} erreurs", successCount, errorCount);
        logger.info("=== FIN ENVOI TÂCHES KAFKA ===");
    }

    /**
     * Envoie une seule tâche de partition vers Kafka
     *
     * @param partitionTask Tâche à envoyer
     */
    public void sendSinglePartitionTask(PartitionTask partitionTask) {
        String key = partitionTask.getJobExecutionId() + "-" + partitionTask.getPartitionId();

        logger.info("Envoi tâche unique: partition={}, job={}",
                   partitionTask.getPartitionId(), partitionTask.getJobExecutionId());

        CompletableFuture<SendResult<String, PartitionTask>> future =
            kafkaTemplate.send(partitionTasksTopic, key, partitionTask);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Tâche unique envoyée: partition={}, offset={}",
                          partitionTask.getPartitionId(), result.getRecordMetadata().offset());
            } else {
                logger.error("Échec envoi tâche unique partition={}: {}",
                           partitionTask.getPartitionId(), ex.getMessage(), ex);
            }
        });
    }
}
