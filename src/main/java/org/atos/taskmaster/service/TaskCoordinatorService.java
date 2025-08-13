package org.atos.taskmaster.service;

import org.atos.taskmaster.batch.PartitionDescriptor;
import org.atos.taskmaster.batch.PartitioningService;
import org.atos.taskmaster.dto.PartitionTask;
import org.atos.taskmaster.kafka.TaskProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Service principal du TaskMaster qui orchestre le partitionnement et la création des tâches
 */
@Service
public class TaskCoordinatorService {

    private static final Logger logger = LoggerFactory.getLogger(TaskCoordinatorService.class);

    @Autowired
    private PartitioningService partitioningService;

    @Autowired
    private TaskProducer taskProducer;

    /**
     * Crée un nouveau job de traitement avec ses tâches de partition
     * et les envoie automatiquement vers Kafka
     *
     * @param fileName nom du fichier à traiter
     * @param partitionSize taille de chaque partition
     * @return liste des tâches de partition prêtes pour Kafka
     */
    public JobExecution createPartitioningJob(String fileName, int partitionSize) {
        try {
            logger.info("=== CRÉATION D'UN NOUVEAU JOB DE PARTITIONNEMENT ===");
            logger.info("Fichier: {}, Taille partition: {}", fileName, partitionSize);

            // Étape 1: Générer un ID unique pour ce job
            String jobExecutionId = generateJobExecutionId();
            logger.info("Job ID généré: {}", jobExecutionId);

            // Étape 2: Créer les partitions via le service de partitionnement
            List<PartitionDescriptor> partitions = partitioningService.createPartitions(fileName, partitionSize);
            logger.info("Partitions créées: {}", partitions.size());

            // Étape 3: Convertir les PartitionDescriptor en PartitionTask (DTOs Kafka)
            List<PartitionTask> partitionTasks = convertToPartitionTasks(jobExecutionId, partitions);
            logger.info("Tâches de partition converties: {}", partitionTasks.size());

            // Étape 4: Créer l'objet JobExecution qui contient tout
            JobExecution jobExecution = new JobExecution(
                jobExecutionId,
                fileName,
                partitionSize,
                partitionTasks
            );

            // NOUVELLE ÉTAPE 5: Envoyer les tâches vers Kafka
            logger.info("Envoi des tâches vers Kafka...");
            taskProducer.sendPartitionTasks(partitionTasks, jobExecutionId);

            logger.info("Job créé avec succès: {}", jobExecution);
            logger.info("=== FIN CRÉATION JOB ===");

            return jobExecution;

        } catch (IOException e) {
            logger.error("Erreur lors de la création du job pour le fichier {}: {}", fileName, e.getMessage(), e);
            throw new RuntimeException("Échec de création du job", e);
        }
    }

    /**
     * Convertit une liste de PartitionDescriptor en PartitionTask
     */
    private List<PartitionTask> convertToPartitionTasks(String jobExecutionId, List<PartitionDescriptor> partitions) {
        return partitions.stream()
                .map(descriptor -> new PartitionTask(
                    jobExecutionId,
                    descriptor.getPartitionId(),
                    descriptor.getStartLine(),
                    descriptor.getEndLine(),
                    descriptor.getFileName()
                ))
                .collect(Collectors.toList());
    }

    /**
     * Génère un ID unique pour un job basé sur la date/heure
     */
    private String generateJobExecutionId() {
        LocalDateTime now = LocalDateTime.now();
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
        return "job-" + now.format(formatter) + "-" + System.currentTimeMillis() % 1000;
    }

    /**
     * Classe interne représentant un job complet avec ses tâches
     */
    public static class JobExecution {
        private final String jobExecutionId;
        private final String fileName;
        private final int partitionSize;
        private final List<PartitionTask> partitionTasks;
        private final LocalDateTime createdAt;

        public JobExecution(String jobExecutionId, String fileName, int partitionSize, List<PartitionTask> partitionTasks) {
            this.jobExecutionId = jobExecutionId;
            this.fileName = fileName;
            this.partitionSize = partitionSize;
            this.partitionTasks = partitionTasks;
            this.createdAt = LocalDateTime.now();
        }

        // Getters
        public String getJobExecutionId() { return jobExecutionId; }
        public String getFileName() { return fileName; }
        public int getPartitionSize() { return partitionSize; }
        public List<PartitionTask> getPartitionTasks() { return partitionTasks; }
        public LocalDateTime getCreatedAt() { return createdAt; }
        public int getTotalPartitions() { return partitionTasks.size(); }

        @Override
        public String toString() {
            return String.format("JobExecution[id=%s, file=%s, partitions=%d, partitionSize=%d]",
                               jobExecutionId, fileName, getTotalPartitions(), partitionSize);
        }
    }
}
