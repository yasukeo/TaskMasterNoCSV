package org.atos.taskmaster.dto;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * DTO pour recevoir les résultats des Workers via Kafka
 * Permet au TaskMaster de suivre l'avancement et les erreurs
 */
public class WorkerResult implements Serializable {

    private String jobExecutionId;       // ID du job global
    private int partitionId;             // ID de la partition traitée
    private String workerId;             // ID unique du Worker (ex: "worker-1")
    private TaskStatus status;           // Statut de la tâche
    private int processedRecords;        // Nombre de lignes traitées avec succès
    private int skippedRecords;          // Nombre de lignes ignorées (erreurs de format)
    private String errorMessage;         // Message d'erreur si échec
    private LocalDateTime startedAt;     // Quand le Worker a commencé
    private LocalDateTime completedAt;   // Quand le Worker a terminé

    /**
     * Enum des statuts possibles d'une tâche
     */
    public enum TaskStatus {
        RECEIVED,    // Worker a reçu la tâche
        STARTED,     // Worker a commencé le traitement
        COMPLETED,   // Partition traitée avec succès
        FAILED,      // Échec du traitement
        RETRYING     // Worker va réessayer
    }

    // Constructeur par défaut
    public WorkerResult() {}

    // Constructeur principal
    public WorkerResult(String jobExecutionId, int partitionId, String workerId, TaskStatus status) {
        this.jobExecutionId = jobExecutionId;
        this.partitionId = partitionId;
        this.workerId = workerId;
        this.status = status;
        this.completedAt = LocalDateTime.now();
    }

    // Getters et Setters
    public String getJobExecutionId() { return jobExecutionId; }
    public void setJobExecutionId(String jobExecutionId) { this.jobExecutionId = jobExecutionId; }

    public int getPartitionId() { return partitionId; }
    public void setPartitionId(int partitionId) { this.partitionId = partitionId; }

    public String getWorkerId() { return workerId; }
    public void setWorkerId(String workerId) { this.workerId = workerId; }

    public TaskStatus getStatus() { return status; }
    public void setStatus(TaskStatus status) { this.status = status; }

    public int getProcessedRecords() { return processedRecords; }
    public void setProcessedRecords(int processedRecords) { this.processedRecords = processedRecords; }

    public int getSkippedRecords() { return skippedRecords; }
    public void setSkippedRecords(int skippedRecords) { this.skippedRecords = skippedRecords; }

    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }

    public LocalDateTime getStartedAt() { return startedAt; }
    public void setStartedAt(LocalDateTime startedAt) { this.startedAt = startedAt; }

    public LocalDateTime getCompletedAt() { return completedAt; }
    public void setCompletedAt(LocalDateTime completedAt) { this.completedAt = completedAt; }

    /**
     * Marque le début du traitement
     */
    public void markAsStarted() {
        this.status = TaskStatus.STARTED;
        this.startedAt = LocalDateTime.now();
    }

    /**
     * Marque la fin réussie du traitement
     */
    public void markAsCompleted(int processedRecords, int skippedRecords) {
        this.status = TaskStatus.COMPLETED;
        this.processedRecords = processedRecords;
        this.skippedRecords = skippedRecords;
        this.completedAt = LocalDateTime.now();
    }

    /**
     * Marque un échec avec message d'erreur
     */
    public void markAsFailed(String errorMessage) {
        this.status = TaskStatus.FAILED;
        this.errorMessage = errorMessage;
        this.completedAt = LocalDateTime.now();
    }

    @Override
    public String toString() {
        return String.format("WorkerResult[job=%s, partition=%d, worker=%s, status=%s, processed=%d]",
                           jobExecutionId, partitionId, workerId, status, processedRecords);
    }
}
