package org.atos.taskmaster.batch;

/**
 * Descripteur d'une partition de fichier CSV
 * Contient les informations nécessaires pour qu'un Worker traite une portion spécifique du fichier
 */
public class PartitionDescriptor {
    
    private final int partitionId;        // Identifiant unique de la partition
    private final int startLine;         // Ligne de début (incluse) - 1-based
    private final int endLine;           // Ligne de fin (incluse) - 1-based
    private final String fileName;       // Nom du fichier à traiter
    
    public PartitionDescriptor(int partitionId, int startLine, int endLine, String fileName) {
        this.partitionId = partitionId;
        this.startLine = startLine;
        this.endLine = endLine;
        this.fileName = fileName;
    }
    
    // Getters
    public int getPartitionId() { 
        return partitionId; 
    }
    
    public int getStartLine() { 
        return startLine; 
    }
    
    public int getEndLine() { 
        return endLine; 
    }
    
    public String getFileName() { 
        return fileName; 
    }
    
    /**
     * Calcule le nombre de lignes dans cette partition
     */
    public int getLineCount() {
        return endLine - startLine + 1;
    }
    
    @Override
    public String toString() {
        return String.format("Partition[id=%d, file=%s, lines=%d-%d (%d lignes)]", 
                           partitionId, fileName, startLine, endLine, getLineCount());
    }
}