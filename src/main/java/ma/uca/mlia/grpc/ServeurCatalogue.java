package ma.uca.mlia.grpc;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import ma.uca.mlia.grpc.service.CatalogueServiceImpl;

/**
 * Serveur gRPC autonome (HTTP/2 binaire, pas de JSON).
 * Lancer : mvn compile exec:java
 * Port par defaut 9090, surchargeable par la propriete systeme grpc.port.
 */
public final class ServeurCatalogue {

    private ServeurCatalogue() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = Integer.parseInt(System.getProperty("grpc.port", "9090"));

        CatalogueServiceImpl service = new CatalogueServiceImpl();
        Server serveur = ServerBuilder.forPort(port)
                .addService(service)
                .build()
                .start();

        System.out.println("Serveur gRPC demarre sur le port " + port);
        System.out.println("Catalogue initial : " + service.taille() + " livre(s)");
        System.out.println("Ctrl+C pour arreter.");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                serveur.shutdown().awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        serveur.awaitTermination();
    }
}
