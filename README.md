# Microservice Dashboard sportif - partie Kafka

Prérequis : Java 21, Maven, Docker.

## Fonctionnement

    REST / gRPC -> SportEventProducer -> topic sports-events (3 partitions)
                -> SportEventConsumer -> DashboardStore -> REST / gRPC

- Mode KRaft (sans ZooKeeper).
- Clé du message = sport : l'ordre est garanti pour un même sport.
- L'état est en mémoire et reconstruit au démarrage à partir des messages encore conservés par Kafka (rétention : 7 jours par défaut).
- Prévu pour une seule instance du service : avec plusieurs instances du même groupe, chacune ne verrait qu'une partie des partitions.

## Lancer

    docker compose up -d
    mvn spring-boot:run

## Tester sans REST ni gRPC

    docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic sports-events

Coller puis valider avec Entrée :

    {"sport":"football","matchId":"m1","homeTeam":"EST","awayTeam":"CA","homeScore":1,"awayScore":0,"status":"LIVE"}

La console de l'application doit afficher `Reçu : SportEvent[...]`.

Test automatique (broker embarqué) : `mvn test`

## Pour les binômes REST et gRPC

Ne pas toucher au package `kafka`. Injecter les deux classes suivantes :

| Besoin | Appel |
|---|---|
| Publier un événement | `SportEventProducer.publish(SportEvent)` |
| Lire le dashboard d'un sport | `DashboardStore.getDashboard("football")` |

- REST : ajouter `spring-boot-starter-webmvc`, puis par exemple `GET /dashboard/{sport}` et `POST /events`.
- gRPC : définir un `.proto` avec les mêmes champs que `SportEvent` et `Dashboard`, puis convertir entre les deux.
- `publish` est asynchrone : attendre le `CompletableFuture` si la réponse doit confirmer l'envoi.

## Statistiques et classement

`getDashboard(sport)` renvoie aussi `totalScore` (tous les matchs) et `standings` (matchs `FINISHED` seulement).
Points : football 3 / 1 / 0, autres sports 1 point par victoire (règle simplifiée, à adapter).
