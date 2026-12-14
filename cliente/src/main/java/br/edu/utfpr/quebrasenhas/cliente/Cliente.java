package br.edu.utfpr.quebrasenhas.cliente;

import br.edu.utfpr.quebrasenhas.common.Algoritmo;
import br.edu.utfpr.quebrasenhas.common.rmi.ServicoQuebra;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;

/**
 * Cliente de linha de comando: submete um hash ao coordenador via RMI,
 * registra um callback e acompanha o progresso até a senha ser encontrada
 * ou o espaço de busca se esgotar.
 */
public final class Cliente {

    private static final String ALFABETO_PADRAO = "abcdefghijklmnopqrstuvwxyz0123456789";

    private Cliente() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            imprimirUso();
            System.exit(1);
        }

        String hash = args[0];
        Algoritmo algoritmo = args.length > 1 ? Algoritmo.valueOf(args[1].toUpperCase()) : Algoritmo.MD5;
        String alfabeto = args.length > 2 ? args[2] : ALFABETO_PADRAO;
        int tamMin = args.length > 3 ? Integer.parseInt(args[3]) : 1;
        int tamMax = args.length > 4 ? Integer.parseInt(args[4]) : 6;
        String host = args.length > 5 ? args[5] : "localhost";
        int porta = args.length > 6 ? Integer.parseInt(args[6]) : 1099;

        Registry registry = LocateRegistry.getRegistry(host, porta);
        ServicoQuebra servico = (ServicoQuebra) registry.lookup(ServicoQuebra.NOME_SERVICO);

        System.out.printf("Submetendo job: hash=%s algoritmo=%s alfabeto=%s tamanhos=[%d,%d]%n",
                hash, algoritmo, alfabeto, tamMin, tamMax);

        String jobId = servico.submeterJob(hash, algoritmo, alfabeto, tamMin, tamMax);
        System.out.println("Job submetido: " + jobId);

        ClienteCallbackImpl callback = new ClienteCallbackImpl();
        try {
            servico.registrarCallback(jobId, callback);

            // Ctrl+C no cliente pede ao coordenador para cancelar o job (e, por tabela, parar os
            // workers): mostra o uso de cancelarJob, embora o cancelamento também possa vir do
            // servidor achar a senha primeiro.
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    servico.cancelarJob(jobId);
                } catch (Exception ignorado) {
                    // o processo já está encerrando; não há mais nada a fazer com esse erro
                }
            }, "cancelar-ao-sair"));

            long inicioMs = System.currentTimeMillis();
            callback.aguardarConclusao();
            long duracaoMs = System.currentTimeMillis() - inicioMs;

            System.out.println();
            System.out.println(callback.getResultadoFinal());
            System.out.printf("Tempo total: %.1f s%n", duracaoMs / 1000.0);
        } finally {
            UnicastRemoteObject.unexportObject(callback, true);
        }
    }

    private static void imprimirUso() {
        System.out.println("""
                Uso: cliente <hash> [algoritmo] [alfabeto] [tamMin] [tamMax] [host] [portaRmi]

                  hash       hash alvo em hexadecimal (obrigatório)
                  algoritmo  MD5 ou SHA256 (padrão: MD5)
                  alfabeto   caracteres possíveis da senha (padrão: a-z0-9)
                  tamMin     tamanho mínimo de senha a tentar (padrão: 1)
                  tamMax     tamanho máximo de senha a tentar (padrão: 6)
                  host       endereço do coordenador (padrão: localhost)
                  portaRmi   porta do RMI registry (padrão: 1099)

                Exemplo:
                  cliente e10adc3949ba59abbe56e057f20f883e MD5 abcdefghijklmnopqrstuvwxyz0123456789 1 6
                """);
    }
}
