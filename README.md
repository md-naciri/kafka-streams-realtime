# Kafka Streams TP - Traitement de Données en Temps Réel

Ce projet implémente deux applications utilisant Apache Kafka et Kafka Streams pour le traitement de données en temps réel.

## Structure du Projet

- **weather-analytics** : Application d'analyse de données météorologiques
- **click-tracker** : Application de suivi des clics utilisateur avec interface web

## Applications

### 1. Weather Analytics
Traite les données météorologiques en temps réel :
- Filtre les températures > 30°C
- Convertit Celsius vers Fahrenheit
- Calcule les moyennes par station
- Publie les résultats vers `station-averages`

### 2. Click Tracker
Système complet de suivi des clics :
- Interface web pour générer des clics
- Traitement en temps réel avec Kafka Streams
- API REST pour consulter les statistiques
- Endpoints : `/clicks/count` et `/clicks/count/{userId}`

## Démarrage Rapide

### 1. Démarrer Kafka
```bash
docker-compose up -d
```

### 2. Lancer Weather Analytics
```bash
cd weather-analytics
mvn clean compile exec:java
```

### 3. Lancer Click Tracker
```bash
cd click-tracker
mvn spring-boot:run
```

L'interface web est accessible sur http://localhost:8080

## Topics Kafka

- `weather-data` : Données météo (format: station,temperature,humidity)
- `station-averages` : Moyennes calculées par station
- `clicks` : Événements de clic utilisateur
- `click-counts` : Compteurs de clics par utilisateur

## Prérequis

- Java 17+
- Maven 3.6+
- Docker & Docker Compose