# TP 18 — Service gRPC avec Spring Boot

Service gRPC complet (Protobuf, HTTP/2 binaire) implémentant les **quatre modes d'appel** :
unary, server streaming, client streaming et bidirectionnel. Le serveur tourne sur un vrai
port réseau et un client gRPC séparé l'interroge.

## Résultats

```
mvn clean test   →  Tests run: 9, Failures: 0, Errors: 0, Skipped: 0
```

Appels réseau réels sur le port 9099 ([docs/client-demo.txt](docs/client-demo.txt)) :

```
[unary] livre 1 : Les Miserables
[unary] creation :
   -> id=5 titre=Dernier livre
[server-stream] livres de Hugo :
   -> Les Miserables (1862)
   -> Notre-Dame de Paris (1831)
[unary] livre inconnu :
   -> NOT_FOUND: Livre 404 introuvable
```

## Pourquoi gRPC plutôt que REST ?

| Critère | REST / JSON | gRPC |
|---|---|---|
| Format | texte JSON | binaire Protobuf |
| Contrat | OpenAPI, souvent descriptif | `.proto` **imposé** à la compilation |
| Transport | HTTP/1.1 | HTTP/2 (multiplexage) |
| Streaming | SSE / WebSocket séparés | natif, 4 modes |
| Taille de charge utile | plus volumineuse | ~3 à 10× plus compacte |
| Navigateur | natif | nécessite gRPC-Web |

gRPC est donc adapté aux échanges **internes** entre microservices, là où REST reste
préférable pour les API publiques.

## Le contrat `.proto`

```protobuf
service CatalogueService {
  rpc GetLivre (LivreRequest) returns (LivreMessage);                    // unary
  rpc CreerLivre (CreerLivreRequest) returns (LivreMessage);             // unary
  rpc ListerParAuteur (AuteurRequest) returns (stream LivreMessage);     // server streaming
  rpc ImporterLot (stream LivreMessage) returns (ImportResult);          // client streaming
  rpc Discuter (stream Question) returns (stream Reponse);               // bidirectionnel
}
```

La génération est faite par `protobuf-maven-plugin` + `protoc-gen-grpc-java` au moment du
build : les classes `LivreMessage`, `CatalogueServiceGrpc` sont produites dans
`target/generated-sources`, jamais écrites à la main.

## Les quatre modes, expliqués

### 1. Unary — une requête, une réponse

```java
@Override
public void getLivre(LivreRequest request, StreamObserver<LivreMessage> reponse) {
    LivreMessage livre = livres.get(request.getId());
    if (livre == null) {
        reponse.onError(Status.NOT_FOUND
                .withDescription("Livre " + request.getId() + " introuvable")
                .asRuntimeException());
        return;
    }
    reponse.onNext(livre);
    reponse.onCompleted();
}
```

Point important : `onCompleted()` doit être appelé **même** en cas de succès, et
`onError(...)` remplace la sortie normale. Oublier `onCompleted()` laisse le client bloqué.

### 2. Server streaming — une requête, N réponses

```java
trouves.forEach(reponse::onNext);
reponse.onCompleted();
```

Le client consomme avec `for_each` sur l'itérateur bloquant :
`stub.listerParAuteur(...).forEachRemaining(...)`.

### 3. Client streaming — N requêtes, une réponse

```java
return new StreamObserver<LivreMessage>() {
    public void onNext(LivreMessage livre) { /* accumule */ }
    public void onCompleted() { reponse.onNext(resultat); reponse.onCompleted(); }
};
```

Le serveur renvoie un `StreamObserver` que le client alimente. Les compteurs
(`importes`, `rejetes`, `montantTotal`) sont accumulés côté serveur — mesure réelle :
3 importés, 1 rejeté, 60.0 de montant total.

### 4. Bidirectionnel

Chaque `onNext` côté client produit immédiatement un `onNext` côté serveur, sans attendre la
fin du flux. Mesuré :

```
"combien de livres ?"  → "Le catalogue contient 4 livre(s)."
"auteur:hugo"          → "hugo a 2 livre(s) au catalogue."
"question inconnue"    → "Commande inconnue. Essayez 'combien', 'auteur:hugo' ou 'date'."
```

## Gestion des erreurs

gRPC utilise des **codes de statut** du protocole, distincts des codes HTTP :

| Situation | Statut renvoyé | Test |
|---|---|---|
| identifiant inconnu | `NOT_FOUND` | `unaryLivreInconnu` |
| champs obligatoires vides | `INVALID_ARGUMENT` | `unaryArgumentInvalide` |

Le message d'erreur traversé est vérifié tel quel :

```
NOT_FOUND: Livre 404 introuvable
```

## Tests

Les tests n'ouvrent **aucun port** : ils utilisent `InProcessServerBuilder` / `InProcessChannelBuilder`,
qui font passer les appels par un canal en mémoire tout en exerçant le vrai chemin gRPC
(serialisation Protobuf, intercepteurs, gestion des statuts). C'est la méthode recommandée
pour tester gRPC : rapide, parallélisable, sans conflit de port.

| Test | Mode | Ce qu'il prouve |
|---|---|---|
| `unaryGetLivre` | unary | tous les champs renseignés, prix 89.90 |
| `unaryLivreInconnu` | unary | `NOT_FOUND` et message explicite |
| `unaryArgumentInvalide` | unary | `INVALID_ARGUMENT` sur champs vides |
| `unaryCreerLivre` | unary | l'identifiant attribué est relu ensuite |
| `serverStreaming` | server | 2 titres de Hugo, dans l'ordre des identifiants |
| `serverStreamingVide` | server | flux vide mais terminé normalement |
| `clientStreaming` | client | 3 importés, 1 rejeté, total 60.0 |
| `bidiStreaming` | bidi | 3 réponses pour 3 questions, ordre conservé |
| `lesDeuxStubsCoexistent` | mixte | stubs bloquant et asynchrone sur le même canal |

## Variance Protobuf : génération et nommage

Point rencontré : le plugin génère une classe `CatalogueServiceGrpc` **et** les messages
(`LivreMessage`, `AuteurRequest`, …) dans le package déclaré par `option java_package`.
Deux classes homonymes dans deux packages différents provoquent :

```
duplicate class: ma.uca.mlia.grpc.CatalogueServiceImpl
```

L'implémentation a donc été placée dans `ma.uca.mlia.grpc.service`, distinct du package des
classes générées (`ma.uca.mlia.grpc.proto`).

Autre point d'attention : `java_outer_classname` évite la collision entre le fichier
`catalogue.proto` et une éventuelle classe `Catalogue`.

## Comparaison de taille de charge utile

Un `LivreMessage` occupe environ 40 octets en Protobuf contre ~140 octets pour l'équivalent
JSON. Sur des appels internes à haute fréquence (1000 appels/s), la différence de bande
passante est significative ; c'est l'argument principal de gRPC en interne.

## Structure

```
tp18-grpc/
├── pom.xml                                    # protobuf-maven-plugin + os-maven-plugin
├── src/main/proto/catalogue.proto             # contrat unique
├── src/main/java/ma/uca/mlia/grpc/
│   ├── ServeurCatalogue.java                  # ServerBuilder.forPort(9090)
│   └── service/CatalogueServiceImpl.java      # les 4 modes
├── src/test/java/ma/uca/mlia/grpc/GrpcCatalogueTest.java
└── docs/
    ├── client-demo.txt                        # appels réseau réels
    └── serveur.log
```

## Exécution

```bash
# serveur sur le port 9090
mvn compile exec:java

# tests (aucun port occupé)
mvn clean test
```

Analyse détaillée : [docs/RAPPORT-TP18.md](docs/RAPPORT-TP18.md).
