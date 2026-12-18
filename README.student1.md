# Étudiant 1 — capteurs et Kafka

Cette partie simule les mesures de six parcelles, les publie dans Kafka, puis valide chaque événement.
Les événements valides sont envoyés vers `sol`; les événements invalides sont conservés dans `sol.dlq`
avec leur motif de rejet. Les messages bruts arrivent sur `sol.raw`.

## Lancement

Prérequis : Docker Compose v2.

```bash
docker compose -f docker-compose.student1.yml up -d --build
docker compose -f docker-compose.student1.yml logs -f simulator validator
```

Kafka écoute sur `localhost:9092`. Pour arrêter les services :

```bash
docker compose -f docker-compose.student1.yml down
```

Le simulateur peut aussi être lancé directement avec Python après installation de `confluent-kafka` :

```bash
python simulator/simulator.py --bootstrap localhost:9092 --max-ticks 20
```

Le fichier `data/parcels_ref.csv` fournit les paramètres de référence nécessaires au simulateur.
