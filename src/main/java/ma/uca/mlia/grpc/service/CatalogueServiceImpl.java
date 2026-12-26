package ma.uca.mlia.grpc.service;

import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import ma.uca.mlia.grpc.proto.AuteurRequest;
import ma.uca.mlia.grpc.proto.CatalogueServiceGrpc;
import ma.uca.mlia.grpc.proto.CreerLivreRequest;
import ma.uca.mlia.grpc.proto.ImportResult;
import ma.uca.mlia.grpc.proto.LivreMessage;
import ma.uca.mlia.grpc.proto.LivreRequest;
import ma.uca.mlia.grpc.proto.Question;
import ma.uca.mlia.grpc.proto.Reponse;

/**
 * Implementation du service gRPC. Le catalogue est en memoire : l'objet du TP
 * est le transport RPC et les quatre modes d'appel, pas la persistance.
 *
 * Chaque methode est "reactive" : elle ecrit dans un StreamObserver au lieu de
 * renvoyer une valeur, ce qui unifie les quatre modes d'appel autour d'une seule
 * abstraction.
 */
public class CatalogueServiceImpl extends CatalogueServiceGrpc.CatalogueServiceImplBase {

    private final Map<Long, LivreMessage> livres = new ConcurrentHashMap<>();
    private final AtomicLong compteur = new AtomicLong();

    public CatalogueServiceImpl() {
        creerInterne("Les Miserables", "Hugo", "978-2-01-000001-1", 89.90, 1862);
        creerInterne("Notre-Dame de Paris", "Hugo", "978-2-01-000002-2", 65.00, 1831);
        creerInterne("La Boite a merveilles", "Sefrioui", "978-9954-1-0001-1", 45.00, 1954);
        creerInterne("Le Harem politique", "Mernissi", "978-9954-1-0003-3", 110.00, 1987);
    }

    private LivreMessage creerInterne(String titre, String auteur, String isbn, double prix, int annee) {
        long id = compteur.incrementAndGet();
        LivreMessage livre = LivreMessage.newBuilder()
                .setId(id).setTitre(titre).setAuteur(auteur).setIsbn(isbn)
                .setPrix(prix).setAnnee(annee)
                .build();
        livres.put(id, livre);
        return livre;
    }

    public int taille() {
        return livres.size();
    }

    // ------------------------------------------------------------------
    // 1. Unary : une requete, une reponse
    // ------------------------------------------------------------------

    @Override
    public void getLivre(LivreRequest request, StreamObserver<LivreMessage> reponse) {
        LivreMessage livre = livres.get(request.getId());
        if (livre == null) {
            // NOT_FOUND est un statut du protocole, pas une exception HTTP.
            reponse.onError(Status.NOT_FOUND
                    .withDescription("Livre " + request.getId() + " introuvable")
                    .asRuntimeException());
            return;
        }
        reponse.onNext(livre);
        reponse.onCompleted();
    }

    @Override
    public void creerLivre(CreerLivreRequest request, StreamObserver<LivreMessage> reponse) {
        if (request.getTitre().isBlank() || request.getAuteur().isBlank()) {
            reponse.onError(Status.INVALID_ARGUMENT
                    .withDescription("titre et auteur sont obligatoires")
                    .asRuntimeException());
            return;
        }
        LivreMessage livre = creerInterne(request.getTitre(), request.getAuteur(),
                request.getIsbn(), request.getPrix(), request.getAnnee());
        reponse.onNext(livre);
        reponse.onCompleted();
    }

    // ------------------------------------------------------------------
    // 2. Server streaming : une requete, N reponses
    // ------------------------------------------------------------------

    @Override
    public void listerParAuteur(AuteurRequest request,
            StreamObserver<LivreMessage> reponse) {
        var trouves = livres.values().stream()
                .filter(l -> l.getAuteur().equalsIgnoreCase(request.getAuteur()))
                .sorted((a, b) -> Long.compare(a.getId(), b.getId()))
                .collect(Collectors.toList());

        trouves.forEach(reponse::onNext);
        reponse.onCompleted();
    }

    // ------------------------------------------------------------------
    // 3. Client streaming : N requetes, une reponse
    // ------------------------------------------------------------------

    @Override
    public StreamObserver<LivreMessage> importerLot(StreamObserver<ImportResult> reponse) {
        return new StreamObserver<>() {
            private int importes;
            private int rejetes;
            private double montant;

            @Override
            public void onNext(LivreMessage livre) {
                if (livre.getTitre().isBlank()) {
                    rejetes++;
                    return;
                }
                // L'identifiant envoye par le client est ignore : c'est le
                // serveur qui l'attribue.
                creerInterne(livre.getTitre(), livre.getAuteur(), livre.getIsbn(),
                        livre.getPrix(), livre.getAnnee());
                importes++;
                montant += livre.getPrix();
            }

            @Override
            public void onError(Throwable t) {
                // Rien a faire : le client a abandonne le flux.
            }

            @Override
            public void onCompleted() {
                reponse.onNext(ImportResult.newBuilder()
                        .setImportes(importes)
                        .setRejetes(rejetes)
                        .setMontantTotal(montant)
                        .build());
                reponse.onCompleted();
            }
        };
    }

    // ------------------------------------------------------------------
    // 4. Bidirectionnel : N requetes et N reponses entrelacees
    // ------------------------------------------------------------------

    @Override
    public StreamObserver<Question> discuter(StreamObserver<Reponse> reponse) {
        return new StreamObserver<>() {
            @Override
            public void onNext(Question question) {
                String texte = question.getTexte().toLowerCase();
                long total = livres.size();

                String reponseTexte;
                if (texte.contains("combien")) {
                    reponseTexte = "Le catalogue contient " + total + " livre(s).";
                } else if (texte.startsWith("auteur:")) {
                    String auteur = texte.substring("auteur:".length()).trim();
                    long compte = livres.values().stream()
                            .filter(l -> l.getAuteur().equalsIgnoreCase(auteur))
                            .count();
                    reponseTexte = auteur + " a " + compte + " livre(s) au catalogue.";
                } else if (texte.contains("date")) {
                    reponseTexte = "Nous sommes le " + LocalDate.now() + ".";
                } else {
                    reponseTexte = "Commande inconnue. Essayez 'combien', 'auteur:hugo' ou 'date'.";
                }

                // Une reponse est emise pour chaque question, sans attendre la fin.
                reponse.onNext(Reponse.newBuilder()
                        .setTexte(reponseTexte)
                        .setNbLivres(total)
                        .build());
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onCompleted() {
                reponse.onCompleted();
            }
        };
    }
}
