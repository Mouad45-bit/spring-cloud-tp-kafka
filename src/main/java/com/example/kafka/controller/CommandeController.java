package com.example.kafka.controller;

import com.example.kafka.model.Commande;
import com.example.kafka.producer.CommandeProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/commandes")
@RequiredArgsConstructor
public class CommandeController {

    private final CommandeProducer producer;

    @PostMapping
    public ResponseEntity<String> creerCommande(
            @RequestBody Commande commande) {

        producer.envoyerCommande(commande);

        return ResponseEntity.ok("Commande envoyée");
    }
}