package com.example.kafka.consumer1;

import com.example.kafka.model.Commande;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class StockConsumer {

    @KafkaListener(
            topics = "commandes",
            groupId = "stock-group"
    )
    public void recevoir(Commande commande) {
        log.info("Serveur Stock 1: {}", commande.getProduit());
    }
}