package br.edu.utfpr.quebrasenhas.worker;

import br.edu.utfpr.quebrasenhas.common.EspacoBusca;
import br.edu.utfpr.quebrasenhas.common.Hashing;
import br.edu.utfpr.quebrasenhas.common.mensagens.ResultadoMsg;
import br.edu.utfpr.quebrasenhas.common.mensagens.StatusResultado;
import br.edu.utfpr.quebrasenhas.common.mensagens.TarefaMsg;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Testa um lote inteiro (um intervalo de índices de senha), dividindo-o
 * entre as threads do pool do worker.
 * <p>
 * Dois mecanismos de concorrência trabalham juntos aqui:
 * <ul>
 *   <li>um {@link AtomicBoolean} <b>novo a cada lote</b> faz as threads
 *       irmãs (as que dividem o mesmo lote) pararem assim que uma delas
 *       acha a senha — sem ele, as outras continuariam testando candidatas
 *       inúteis até o fim da sua fatia;</li>
 *   <li>a cada 10.000 senhas testadas, cada thread também consulta o
 *       {@link GerenciadorCancelamentos} do worker: se o job já foi
 *       cancelado por outro worker, todas param cedo e o lote volta como
 *       {@link StatusResultado#INTERROMPIDO}.</li>
 * </ul>
 */
public class CalculadorLote {

    /** A cada quantas senhas testadas uma thread consulta o cancelamento do job. */
    private static final long INTERVALO_CHECAGEM_CANCELAMENTO = 10_000;

    private final ExecutorService pool;
    private final int numThreads;

    public CalculadorLote(ExecutorService pool, int numThreads) {
        this.pool = pool;
        this.numThreads = numThreads;
    }

    public ResultadoMsg processar(TarefaMsg tarefa, String workerId, GerenciadorCancelamentos cancelamentos) {
        long inicioMs = System.currentTimeMillis();

        long total = tarefa.fim() - tarefa.inicio();
        int partes = (int) Math.max(1, Math.min(numThreads, total));
        long tamanhoParte = (total + partes - 1) / partes; // divisão arredondada para cima

        // Um AtomicBoolean por lote: compartilhado só pelas threads deste lote, nunca reaproveitado.
        AtomicBoolean encontrou = new AtomicBoolean(false);
        AtomicReference<String> senhaAchada = new AtomicReference<>();
        AtomicLong totalTestadas = new AtomicLong(0);

        List<Future<?>> futuros = new ArrayList<>(partes);
        for (int p = 0; p < partes; p++) {
            long ini = tarefa.inicio() + p * tamanhoParte;
            long fimParte = Math.min(ini + tamanhoParte, tarefa.fim());
            if (ini >= fimParte) {
                continue;
            }
            futuros.add(pool.submit(() ->
                    buscarNaFaixa(ini, fimParte, tarefa, cancelamentos, encontrou, senhaAchada, totalTestadas)));
        }

        aguardarTodos(futuros);

        boolean cancelado = cancelamentos.estaCancelado(tarefa.jobId());
        StatusResultado status;
        String senha = null;
        if (encontrou.get()) {
            status = StatusResultado.ENCONTRADA;
            senha = senhaAchada.get();
        } else if (cancelado) {
            status = StatusResultado.INTERROMPIDO;
        } else {
            status = StatusResultado.NAO_ENCONTRADA;
        }

        long tempoMs = System.currentTimeMillis() - inicioMs;
        return new ResultadoMsg(tarefa.jobId(), tarefa.loteId(), workerId, status, senha, totalTestadas.get(), tempoMs);
    }

    private void buscarNaFaixa(
            long inicio,
            long fimExclusivo,
            TarefaMsg tarefa,
            GerenciadorCancelamentos cancelamentos,
            AtomicBoolean encontrou,
            AtomicReference<String> senhaAchada,
            AtomicLong totalTestadas) {

        long testadasNestaFaixa = 0;
        for (long i = inicio; i < fimExclusivo; i++) {
            if (testadasNestaFaixa % INTERVALO_CHECAGEM_CANCELAMENTO == 0
                    && (encontrou.get() || cancelamentos.estaCancelado(tarefa.jobId()))) {
                break; // outra thread achou, ou o job foi cancelado por outro worker
            }

            String candidata = EspacoBusca.indiceParaSenha(i, tarefa.alfabeto(), tarefa.tamanho());
            testadasNestaFaixa++;

            if (Hashing.confere(candidata, tarefa.hash(), tarefa.algoritmo())) {
                // compareAndSet garante que, mesmo que duas threads cheguem aqui "ao mesmo tempo"
                // (não deveria acontecer, já que cada senha é única, mas o código não confia nisso),
                // só a primeira grava a senha encontrada.
                if (encontrou.compareAndSet(false, true)) {
                    senhaAchada.set(candidata);
                }
                break;
            }
        }
        totalTestadas.addAndGet(testadasNestaFaixa);
    }

    private void aguardarTodos(List<Future<?>> futuros) {
        for (Future<?> f : futuros) {
            try {
                f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrompido ao esperar o cálculo do lote", e);
            } catch (ExecutionException e) {
                throw new IllegalStateException("falha ao calcular parte do lote", e.getCause());
            }
        }
    }
}
