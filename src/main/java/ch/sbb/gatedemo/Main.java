package ch.sbb.gatedemo;

import ch.sbb.gatedemo.gate.GateApp;
import ch.sbb.gatedemo.producer.ProducerApp;
import ch.sbb.gatedemo.service.ExternalServiceApp;
import ch.sbb.gatedemo.verifier.VerifierApp;
import ch.sbb.gatedemo.worker.WorkerApp;

import java.util.Arrays;

/** Single entry point; docker-compose picks the role with the container command. */
public final class Main {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: <producer|service|worker|gate|verifier>");
            System.exit(2);
        }
        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        switch (args[0]) {
            case "producer" -> ProducerApp.run(rest);
            case "service" -> ExternalServiceApp.run(rest);
            case "worker" -> WorkerApp.run(rest);
            case "gate" -> GateApp.run(rest);
            case "verifier" -> VerifierApp.run(rest);
            default -> {
                System.err.println("unknown role: " + args[0]);
                System.exit(2);
            }
        }
    }
}
