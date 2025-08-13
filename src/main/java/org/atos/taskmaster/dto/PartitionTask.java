package org.atos.taskmaster.dto;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * DTO représentant une tâche de partition à envoyer aux Workers via Kafka
 * Contient toutes les informations nécessaires pour qu'un Worker traite sa portion du fichier
 */
public class PartitionTask implements Serializable {

    private String jobExecutionId;      // ID unique du job global
    private int partitionId;            // ID de cette partition (0, 1, 2...)
    private int startLine;              // Ligne de début (incluse)
    private int endLine;                // Ligne de fin (incluse)
    private String fileName;            // Nom du fichier à traiter
    private LocalDateTime createdAt;    // Timestamp de création

    // Constructeur par défaut (requis pour sérialisation JSON)
    public PartitionTask() {
        this.createdAt = LocalDateTime.now();
    }

    // Constructeur principal
    public PartitionTask(String jobExecutionId, int partitionId, int startLine, int endLine, String fileName) {
        this.jobExecutionId = jobExecutionId;
        this.partitionId = partitionId;
        this.startLine = startLine;
        this.endLine = endLine;
        this.fileName = fileName;
        this.createdAt = LocalDateTime.now();
    }

    // Getters et Setters
    public String getJobExecutionId() { return jobExecutionId; }
    public void setJobExecutionId(String jobExecutionId) { this.jobExecutionId = jobExecutionId; }

    public int getPartitionId() { return partitionId; }
    public void setPartitionId(int partitionId) { this.partitionId = partitionId; }

    public int getStartLine() { return startLine; }
    public void setStartLine(int startLine) { this.startLine = startLine; }

    public int getEndLine() { return endLine; }
    public void setEndLine(int endLine) { this.endLine = endLine; }

    public String getFileName() { return fileName; }
    public void setFileName(String fileName) { this.fileName = fileName; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    /**
     * Calcule le nombre de lignes dans cette partition
     */
    public int getLineCount() {
        return endLine - startLine + 1;
    }

    @Override
    public String toString() {
        return String.format("PartitionTask[job=%s, partition=%d, lines=%d-%d (%d lignes), file=%s]",
                           jobExecutionId, partitionId, startLine, endLine, getLineCount(), fileName);
    }
}
