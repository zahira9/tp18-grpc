# Rapport TP 18 — Service gRPC avec Spring Boot

## 1. Objectif

Implémenter un service gRPC complet et vérifier, par l'exécution, les quatre modes d'appel
offerts par le protocole, ainsi que la gestion des erreurs et le comportement du contrat
Protobuf à la compilation.

## 2. Qu'est-ce que gRPC apporte dans une architecture microservices ?

| Problème | Solution gRPC |
|---|---|
| Contrat REST souvent désynchronisé du code | `.proto` unique, génération imposée à la compilation |
| Charge utile JSON volumineuse | Protobuf binaire, champs numérotés |
| Streaming REST non standardisé | 4 modes natifs sur HTTP/2 |
| Génération de client manuelle | `protoc` produit le stub client dans 11 langages |
| Latence due à l'établissement de connexion | multiplexage HTTP/2, une connexion pour N appels |

Contrepartie principale : un navigateur ne parle pas gRPC nativement (il faut gRPC-Web et un
proxy), et le binaire est moins lisible en débogage (`grpcurl` ou réflexion nécessaires).

## 3. Le contrat

`syntax = "proto3"` est le contrat **complet** : types de messages, service et signatures de
méthodes. Tout écart côté client ou serveur casse la compilation, ce qui est impossible avec
une API REST documentée seulement par Swagger.

```protobuf
rpc ListerParAuteur (AuteurRequest) returns (stream LivreMessage);
```

Le mot `stream` devant `LivreMessage` **est** la déclaration du mode server streaming : le
mode d'appel est donc une information du contrat, pas une convention d'implémentation.

## 4. Les quatre modes, vus du code

### 4.1 Unary

```java
public void getLivre(LivreRequest request, StreamObserver<LivreMessage> reponse)
```

Le mode est le plus proche de REST : un appel, une réponse. Particularité gRPC : la méthode ne
retourne rien, elle écrit dans le `StreamObserver`. Oublier `onCompleted()` bloque le client
jusqu'au timeout.

### 4.2 Server streaming

Le serveur émet un `onNext` par résultat puis un `onCompleted`. Côté client :

```java
stub.listerParAuteur(AuteurRequest.newBuilder().setAuteur("Hugo").build())
    .forEachRemaining(l -> ...);
```

Résultat mesuré : 2 livres, dans l'ordre des identifiants. Sans résultat, le flux est simple-
ment vide : ce n'est **pas** une erreur, d'où le test `serverStreamingVide`.

### 4.3 Client streaming

Le serveur retourne un `StreamObserver` que le client alimente. Les compteurs sont accumulés
puis envoyés une seule fois dans `onCompleted` :

```
onNext(A, prix 10)  → importes=1, montant=10
onNext(B, prix 20)  → importes=2, montant=30
onNext(C, prix 30)  → importes=3, montant=60
onNext("", prix 99) → rejetes=1
onCompleted()       → ImportResult{3, 1, 60.0}
```

Vérifié par `clientStreaming`. La validation se fait **par élément**, ce qui permet de rejeter
une ligne sans annuler tout le lot — comportement adapté à un import de masse.

### 4.4 Bidirectionnel

Chaque `onNext` côté client produit un `onNext` côté serveur **immédiatement**, sans attendre la
fin du flux. C'est la seule différence structurelle avec le client streaming, mais elle change
l'usage : on obtient une conversation (chat, télémétrie interactive), pas un traitement par
lots.

## 5. Erreurs : statuts gRPC vs codes HTTP

| Cas | gRPC | REST équivalent |
|---|---|---|
| identifiant inexistant | `NOT_FOUND` | 404 |
| argument invalide | `INVALID_ARGUMENT` | 400 |
| non authentifié | `UNAUTHENTICATED` | 401 |
| délai dépassé | `DEADLINE_EXCEEDED` | 504 (environ) |

Les tests vérifient le **code** et le **message** :

```java
.satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT));
```

et le message complet côté client :

```
NOT_FOUND: Livre 404 introuvable
```

L'usage de `Status.*.asRuntimeException()` est obligatoire : lever une exception Java simple
serait traduit en `UNKNOWN`, ce qui perd toute l'information de diagnostic.

## 6. Tests in-process

`InProcessServerBuilder` / `InProcessChannelBuilder` font passer les appels par un canal
mémoire en exerçant le **vrai** chemin gRPC : sérialisation Protobuf, interception, statuts.
Avantages décisifs pour une CI :

- aucun port ouvert, donc aucune collision ;
- pas d'attente d'établissement de connexion ;
- exécution en 0,96 s pour les 9 tests.

## 7. Validation réseau réelle

Au-delà des tests, le serveur a été lancé sur le port 9099 et interrogé par un client compilé
séparément. Vérifications :

```
Serveur gRPC demarre sur le port 9099
Catalogue initial : 4 livre(s)
```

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

Le port a été confirmé en écoute (`Get-NetTCPConnection -LocalPort 9099 -State Listen`),
puis le processus arrêté. Cela prouve que le transport fonctionne réellement, et pas seulement
le canal en mémoire des tests.

## 8. Incidents rencontrés

### `duplicate class: ma.uca.mlia.grpc.CatalogueServiceImpl`

Le plugin génère `CatalogueServiceGrpc` dans le package déclaré par `option java_package`.
L'implémentation Java avait été écrite dans `ma.uca.mlia.grpc` alors que son **dossier** était
`ma/uca/mlia/grpc/service/` : la déclaration `package` ne correspondait pas au chemin, provoquant
un conflit de nom avec la classe générée.

Correction :

1. `package ma.uca.mlia.grpc.service;` aligné sur le chemin ;
2. séparation nette entre le package généré (`…grpc.proto`) et le code écrit à la main
   (`…grpc.service`).

Leçon : quand un build génère du code, il faut **isoler physiquement** les sources générées des
sources manuelles, et vérifier avec
`Get-ChildItem -Recurse target/generated-sources -Filter *.java`.

## 9. Chiffres et comparaison

| Élément | Valeur |
|---|---|
| Durée des 9 tests in-process | 0,96 s |
| Message `LivreMessage` complet | ~40 octets Protobuf (≈140 octets JSON) |
| Compatibilité ascendante d'un `.proto` | ajout de champs avec nouveaux numéros |
| Rupture de compatibilité | changer le **numéro** d'un champ existant |

Le point sur les numéros de champs est le piège le plus coûteux : réutiliser un numéro supprimé
pour un autre type provoque des désérialisations silencieusement fausses, pas une erreur.

## 10. Limites

- **Catalogue en mémoire** : le service illustre le transport, pas la persistance. Un
  couplage avec le TP 5 (Spring Data JPA) serait l'étape suivante.
- **Pas de Spring Boot starter gRPC** : le serveur est lancé explicitement par
  `ServerBuilder.forPort(...)`. Le starter `grpc-spring-boot-starter` apporterait
  l'auto-configuration et l'intégration au cycle de vie du contexte Spring.
- **Pas de TLS** : `usePlaintext()` en test et en démonstration. En production,
  `ServerBuilder.useTransportSecurity(...)` avec certificats est indispensable.
- **Pas d'authentification** : aucun intercepteur d'authentification ; en pratique on utilise
  des métadonnées (`Authorization`) et un intercepteur côté serveur.
- **Pas de réflexion** : sans `grpc-services` (`ProtoReflectionService`), `grpcurl` ne peut pas
  découvrir les services à chaud.
