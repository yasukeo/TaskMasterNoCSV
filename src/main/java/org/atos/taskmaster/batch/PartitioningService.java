package org.atos.taskmaster.batch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;

/**
 * Service responsable du partitionnement intelligent des fichiers CSV
 * Découpe un gros fichier en partitions de taille définie pour traitement parallèle
 */
@Service
public class PartitioningService {

    private static final Logger logger = LoggerFactory.getLogger(PartitioningService.class);

    /**
     * Crée les partitions pour un fichier CSV donné
     *
     * @param fileName nom du fichier dans les ressources (ex: "people-2000000.csv")
     * @param partitionSize nombre de lignes par partition (ex: 1000)
     * @return liste des descripteurs de partition
     * @throws IOException si erreur de lecture du fichier
     */
    public List<PartitionDescriptor> createPartitions(String fileName, int partitionSize) throws IOException {

        logger.info("Début du partitionnement du fichier: {} avec taille de partition: {}", fileName, partitionSize);

        // Étape 1: Compter le nombre total de lignes
        int totalLines = countTotalLines(fileName);
        logger.info("Nombre total de lignes dans {}: {}", fileName, totalLines);

        // Étape 2: Calculer le nombre de partitions nécessaires
        // On ignore la ligne d'en-tête (ligne 1), donc on travaille avec totalLines - 1
        int dataLines = totalLines - 1; // Exclure l'en-tête
        int numberOfPartitions = (int) Math.ceil((double) dataLines / partitionSize);

        logger.info("Création de {} partitions pour {} lignes de données", numberOfPartitions, dataLines);

        // Étape 3: Créer les descripteurs de partition
        List<PartitionDescriptor> partitions = new ArrayList<>();

        for (int i = 0; i < numberOfPartitions; i++) {
            // Calculer les lignes de début et fin pour cette partition
            int startLine = (i * partitionSize) + 2; // +2 car ligne 1 = en-tête, on commence à ligne 2
            int endLine = Math.min(startLine + partitionSize - 1, totalLines); // -1 car endLine est incluse

            PartitionDescriptor partition = new PartitionDescriptor(i, startLine, endLine, fileName);
            partitions.add(partition);

            logger.debug("Partition créée: {}", partition);
        }

        logger.info("Partitionnement terminé: {} partitions créées", partitions.size());
        return partitions;
    }

    /**
     * Compte le nombre total de lignes dans un fichier CSV
     * Utilise une lecture streaming pour éviter de charger tout en mémoire
     */
    private int countTotalLines(String fileName) throws IOException {
        ClassPathResource resource = new ClassPathResource(fileName);

        logger.debug("Comptage des lignes du fichier: {}", fileName);

        int lineCount = 0;
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(resource.getInputStream()))) {
            // On lit ligne par ligne sans stocker le contenu
            while (reader.readLine() != null) {
                lineCount++;
            }
        }

        logger.debug("Comptage terminé: {} lignes", lineCount);
        return lineCount;
    }
}
