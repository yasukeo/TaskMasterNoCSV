package org.atos.taskmaster.service;

import org.atos.taskmaster.dto.PartitionTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Test runner pour valider l'intégration complète :
 * Partitionnement -> Conversion DTO -> Envoi Kafka
 */
@Component
public class ConversionTestRunner implements CommandLineRunner {

    private static final Logger logger = LoggerFactory.getLogger(ConversionTestRunner.class);

    @Autowired
    private TaskCoordinatorService taskCoordinatorService;

    @Override
    public void run(String... args) throws Exception {
        logger.info("=== TEST INTÉGRATION COMPLÈTE: PARTITIONING -> KAFKA ===");

        try {
            // Test avec notre fichier de 2 millions de contrats
            String fileName = "people-2000000.csv";
            int partitionSize = 20000; // 20K lignes par partition

            logger.info("Démarrage du test avec fichier: {}, taille partition: {}", fileName, partitionSize);

            // Appel du service principal qui fait TOUT :
            // 1. Partitionnement du fichier
            // 2. Conversion en DTOs
            // 3. Envoi vers Kafka (va échouer si Kafka n'est pas démarré, mais on continue)
            TaskCoordinatorService.JobExecution jobExecution =
                taskCoordinatorService.createPartitioningJob(fileName, partitionSize);

            // Affichage des résultats
            logger.info("=== RÉSULTAT DU TEST ===");
            logger.info("Job créé: {}", jobExecution);
            logger.info("Nombre de tâches Kafka générées: {}", jobExecution.getTotalPartitions());

            List<PartitionTask> tasks = jobExecution.getPartitionTasks();
            if (!tasks.isEmpty()) {
                logger.info("Première tâche Kafka: {}", tasks.get(0));
                logger.info("Dernière tâche Kafka: {}", tasks.get(tasks.size() - 1));
            }

            logger.info("=== TEST INTÉGRATION RÉUSSI ! ===");
            logger.info("NOTE: L'envoi Kafka peut avoir échoué si Kafka n'est pas démarré, mais le partitionnement fonctionne !");

        } catch (Exception e) {
            logger.error("=== ÉCHEC DU TEST INTÉGRATION ===");
            logger.error("Erreur: {}", e.getMessage(), e);

            // Afficher des conseils de dépannage
            logger.error("CONSEILS DE DÉPANNAGE:");
            logger.error("1. Vérifiez que le fichier people-2000000.csv existe dans resources/");
            logger.error("2. Pour Kafka : vérifiez que Kafka est démarré sur localhost:9092");
            logger.error("3. Vérifiez la configuration dans application.properties");
        }
    }
}
