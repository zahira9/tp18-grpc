package ma.uca.mlia.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import ma.uca.mlia.grpc.proto.AuteurRequest;
import ma.uca.mlia.grpc.proto.CatalogueServiceGrpc;
import ma.uca.mlia.grpc.proto.CreerLivreRequest;
import ma.uca.mlia.grpc.proto.ImportResult;
import ma.uca.mlia.grpc.proto.LivreMessage;
import ma.uca.mlia.grpc.proto.LivreRequest;
import ma.uca.mlia.grpc.proto.Question;
import ma.uca.mlia.grpc.proto.Reponse;
import ma.uca.mlia.grpc.service.CatalogueServiceImpl;

class GrpcCatalogueTest {

    private Server serveur;
    private ManagedChannel canal;
    private CatalogueServiceGrpc.CatalogueServiceBlockingStub bloquant;
    private CatalogueServiceGrpc.CatalogueServiceStub asynchrone;
    private CatalogueServiceImpl implementation;

    @BeforeEach
    void demarrer() throws Exception {
        implementation = new CatalogueServiceImpl();
        String nom = InProcessServerBuilder.generateName();
        serveur = InProcessServerBuilder.forName(nom)
                .directExecutor()
                .addService(implementation)
                .build()
                .start();
        canal = InProcessChannelBuilder.forName(nom).directExecutor().build();
        bloquant = CatalogueServiceGrpc.newBlockingStub(canal);
        asynchrone = CatalogueServiceGrpc.newStub(canal);
    }

    @AfterEach
    void arreter() throws Exception {
        canal.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        serveur.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
    }

    @Test
    @DisplayName("Unary : un appel retourne exactement un livre")
    void unaryGetLivre() {
        LivreMessage livre = bloquant.getLivre(LivreRequest.newBuilder().setId(1L).build());

        assertThat(livre.getId()).isEqualTo(1L);
        assertThat(livre.getTitre()).isEqualTo("Les Miserables");
        assertThat(livre.getAuteur()).isEqualTo("Hugo");
        assertThat(livre.getPrix()).isEqualTo(89.90);
    }

    @Test
    @DisplayName("Unary : un identifiant inconnu produit NOT_FOUND et non null")
    void unaryLivreInconnu() {
        assertThatThrownBy(() -> bloquant.getLivre(LivreRequest.newBuilder().setId(999L).build()))
                .isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("NOT_FOUND")
                .hasMessageContaining("introuvable");
    }

    @Test
    @DisplayName("Unary : la validation des arguments remonte INVALID_ARGUMENT")
    void unaryArgumentInvalide() {
        assertThatThrownBy(() -> bloquant.creerLivre(
                CreerLivreRequest.newBuilder().setTitre("").setAuteur("").build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    @DisplayName("Unary : creer un livre l'ajoute au catalogue")
    void unaryCreerLivre() {
        int avant = implementation.taille();

        LivreMessage cree = bloquant.creerLivre(CreerLivreRequest.newBuilder()
                .setTitre("Le Chapelet d'ambre")
                .setAuteur("Sefrioui")
                .setIsbn("978-9954-1-0002-2")
                .setPrix(38.50)
                .setAnnee(1949)
                .build());

        assertThat(cree.getId()).isEqualTo(avant + 1);
        assertThat(implementation.taille()).isEqualTo(avant + 1);
        assertThat(bloquant.getLivre(LivreRequest.newBuilder().setId(cree.getId()).build()).getTitre())
                .isEqualTo("Le Chapelet d'ambre");
    }

    @Test
    @DisplayName("Server streaming : le serveur pousse tous les livres d'un auteur")
    void serverStreaming() {
        List<String> titres = new ArrayList<>();
        bloquant.listerParAuteur(AuteurRequest.newBuilder().setAuteur("Hugo").build())
                .forEachRemaining(l -> titres.add(l.getTitre()));

        assertThat(titres).containsExactly("Les Miserables", "Notre-Dame de Paris");
    }

    @Test
    @DisplayName("Server streaming : un auteur sans livre produit un flux vide mais valide")
    void serverStreamingVide() {
        List<LivreMessage> recus = new ArrayList<>();
        bloquant.listerParAuteur(AuteurRequest.newBuilder().setAuteur("Inconnu").build())
                .forEachRemaining(recus::add);

        assertThat(recus).isEmpty();
    }

    @Test
    @DisplayName("Client streaming : 3 livres envoyes donnent un seul resultat agrege")
    void clientStreaming() throws Exception {
        CountDownLatch fini = new CountDownLatch(1);
        List<ImportResult> resultats = new ArrayList<>();

        StreamObserver<LivreMessage> flux = asynchrone.importerLot(new StreamObserver<>() {
            @Override
            public void onNext(ImportResult valeur) {
                resultats.add(valeur);
            }

            @Override
            public void onError(Throwable t) {
                fini.countDown();
            }

            @Override
            public void onCompleted() {
                fini.countDown();
            }
        });

        flux.onNext(LivreMessage.newBuilder().setTitre("A").setPrix(10).build());
        flux.onNext(LivreMessage.newBuilder().setTitre("B").setPrix(20).build());
        flux.onNext(LivreMessage.newBuilder().setTitre("C").setPrix(30).build());
        flux.onNext(LivreMessage.newBuilder().setTitre("").setPrix(99).build());
        flux.onCompleted();

        assertThat(fini.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(resultats).hasSize(1);
        assertThat(resultats.get(0).getImportes()).isEqualTo(3);
        assertThat(resultats.get(0).getRejetes()).isEqualTo(1);
        assertThat(resultats.get(0).getMontantTotal()).isEqualTo(60.0);
    }

    @Test
    @DisplayName("Bidirectionnel : chaque question recoit sa reponse, dans l'ordre")
    void bidiStreaming() throws Exception {
        CountDownLatch fini = new CountDownLatch(1);
        List<String> reponses = new ArrayList<>();

        StreamObserver<Question> flux = asynchrone.discuter(new StreamObserver<>() {
            @Override
            public void onNext(Reponse valeur) {
                reponses.add(valeur.getTexte());
            }

            @Override
            public void onError(Throwable t) {
                fini.countDown();
            }

            @Override
            public void onCompleted() {
                fini.countDown();
            }
        });

        flux.onNext(Question.newBuilder().setTexte("combien de livres ?").build());
        flux.onNext(Question.newBuilder().setTexte("auteur:hugo").build());
        flux.onNext(Question.newBuilder().setTexte("question inconnue").build());
        flux.onCompleted();

        assertThat(fini.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(reponses).hasSize(3);
        assertThat(reponses.get(0)).contains("contient 4 livre(s)");
        assertThat(reponses.get(1)).contains("hugo a 2 livre(s)");
        assertThat(reponses.get(2)).contains("Commande inconnue");
    }

    @Test
    @DisplayName("Le meme contrat peut etre appele par les deux stubs sur le meme canal")
    void lesDeuxStubsCoexistent() {
        assertThat(bloquant.getLivre(LivreRequest.newBuilder().setId(2L).build()).getTitre())
                .isEqualTo("Notre-Dame de Paris");

        List<String> titres = new ArrayList<>();
        asynchrone.listerParAuteur(AuteurRequest.newBuilder().setAuteur("Mernissi").build(),
                new StreamObserver<>() {
                    @Override
                    public void onNext(LivreMessage valeur) {
                        titres.add(valeur.getTitre());
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onCompleted() {
                    }
                });
        assertThat(titres).containsExactly("Le Harem politique");
    }
}
