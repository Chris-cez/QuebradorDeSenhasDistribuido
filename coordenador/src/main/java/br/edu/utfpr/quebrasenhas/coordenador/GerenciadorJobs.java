package br.edu.utfpr.quebrasenhas.coordenador;

import br.edu.utfpr.quebrasenhas.common.Algoritmo;
import br.edu.utfpr.quebrasenhas.common.EspacoBusca;
import br.edu.utfpr.quebrasenhas.common.EspacoBusca.Lote;
import br.edu.utfpr.quebrasenhas.common.Estado;
import br.edu.utfpr.quebrasenhas.common.Json;
import br.edu.utfpr.quebrasenhas.common.Topicos;
import br.edu.utfpr.quebrasenhas.common.mensagens.ControleMsg;
import br.edu.utfpr.quebrasenhas.common.mensagens.ResultadoMsg;
import br.edu.utfpr.quebrasenhas.common.mensagens.StatusResultado;
import br.edu.utfpr.quebrasenhas.common.mensagens.TarefaMsg;
import br.edu.utfpr.quebrasenhas.common.mensagens.TipoControle;
import br.edu.utfpr.quebrasenhas.common.rmi.ClienteCallback;
import br.edu.utfpr.quebrasenhas.common.rmi.JobNaoEncontradoException;
import br.edu.utfpr.quebrasenhas.common.rmi.StatusJob;
import java.rmi.RemoteException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Dono de todo o estado dos jobs e único ponto que muda esse estado — tanto
 * a partir das chamadas RMI do cliente ({@link #submeterJob},
 * {@link #cancelarJob}, {@link #registrarCallback}) quanto a partir dos
 * resultados que chegam dos workers ({@link #processarResultado}).
 * <p>
 * Os jobs ficam num {@link ConcurrentHashMap}: várias chamadas RMI (uma
 * thread por cliente) e a thread única que consome {@code resultados}
 * acessam o mapa ao mesmo tempo, sem precisar de nenhum lock explícito.
 */
public class GerenciadorJobs {

    private static final Logger log = LoggerFactory.getLogger(GerenciadorJobs.class);

    private final Map<String, Job> jobs = new ConcurrentHashMap<>();
    private final KafkaProducer<String, String> produtor;
    private final long tamanhoLote;

    // Callbacks RMI nunca são chamados pela thread que lê "resultados": um cliente lento ou que
    // caiu não pode travar o processamento dos outros jobs.
    private final ExecutorService executorCallbacks = Executors.newCachedThreadPool();

    // Gerar e publicar todos os lotes de um job pode levar um tempo perceptível (milhares de
    // mensagens para senhas de 6 caracteres); isso roda à parte para submeterJob responder rápido.
    private final ExecutorService executorPublicacao = Executors.newCachedThreadPool();

    public GerenciadorJobs(KafkaProducer<String, String> produtor, long tamanhoLote) {
        this.produtor = produtor;
        this.tamanhoLote = tamanhoLote;
    }

    public String submeterJob(String hash, Algoritmo alg, String alfabeto, int tamMin, int tamMax) {
        List<Lote> lotes = EspacoBusca.gerarLotes(alfabeto, tamMin, tamMax, tamanhoLote);
        String jobId = UUID.randomUUID().toString();
        Job job = new Job(jobId, hash, alg, alfabeto, tamMin, tamMax, lotes.size());
        jobs.put(jobId, job);

        log.info("Job {} submetido: hash={} alg={} tamanhos=[{},{}] -> {} lotes",
                jobId, hash, alg, tamMin, tamMax, lotes.size());

        executorPublicacao.submit(() -> publicarLotes(job, lotes));
        return jobId;
    }

    private void publicarLotes(Job job, List<Lote> lotes) {
        for (Lote lote : lotes) {
            TarefaMsg msg = new TarefaMsg(
                    job.id, lote.id(), job.hash, job.algoritmo, job.alfabeto, lote.tamanho(), lote.inicio(), lote.fim());
            // Chave = loteId, para as mensagens se espalharem entre as partições de "tarefas".
            produtor.send(new ProducerRecord<>(Topicos.TAREFAS, String.valueOf(lote.id()), Json.escrever(msg)),
                    (metadata, excecao) -> {
                        if (excecao != null) {
                            log.error("Falha ao publicar lote {} do job {}", lote.id(), job.id, excecao);
                        }
                    });
        }
        produtor.flush();
        log.info("Todos os {} lotes do job {} foram publicados em '{}'", lotes.size(), job.id, Topicos.TAREFAS);
    }

    public StatusJob consultarStatus(String jobId) throws JobNaoEncontradoException {
        Job job = buscar(jobId);
        long tempoDecorrido = System.currentTimeMillis() - job.criadoEmMs;
        return new StatusJob(
                job.id, job.estado.get(), job.lotesConcluidos.get(), job.totalLotes, tempoDecorrido, job.senhaEncontrada);
    }

    public void registrarCallback(String jobId, ClienteCallback cb) throws JobNaoEncontradoException {
        Job job = buscar(jobId);
        job.callbacks.add(cb);

        // O cliente pode registrar o callback depois do job já ter terminado (ligação lenta, ou
        // simplesmente decidiu acompanhar só depois); sem isso ele nunca saberia o resultado.
        Estado atual = job.estado.get();
        if (atual == Estado.ENCONTRADA) {
            avisarSemTravar(job, cb, c -> c.senhaEncontrada(job.id, job.senhaEncontrada, job.workerQueEncontrou));
        } else if (atual == Estado.ESGOTADO) {
            avisarSemTravar(job, cb, c -> c.espacoEsgotado(job.id));
        }
    }

    public void cancelarJob(String jobId) throws JobNaoEncontradoException {
        Job job = buscar(jobId);
        if (job.estado.compareAndSet(Estado.EM_ANDAMENTO, Estado.CANCELADO)) {
            log.info("Job {} cancelado pelo cliente", jobId);
            publicarCancelar(job.id);
        }
        // Se já não estava EM_ANDAMENTO, o cancelamento chega tarde demais: nada a fazer.
    }

    /** Chamado pelo {@link ConsumidorResultados} para cada {@link ResultadoMsg} recebido. */
    public void processarResultado(ResultadoMsg msg) {
        Job job = jobs.get(msg.jobId());
        if (job == null) {
            log.warn("Resultado para job desconhecido (já removido?): {}", msg.jobId());
            return;
        }

        // Caminho rápido: o job já foi resolvido (achou, esgotou ou foi cancelado) por outra
        // mensagem — não vale a pena nem registrar este resultado atrasado.
        if (job.estado.get() != Estado.EM_ANDAMENTO) {
            return;
        }

        // Lote repetido: o Kafka reentrega um lote cujo worker caiu antes de confirmar o
        // commit. ConcurrentHashMap.newKeySet() garante que só a primeira chegada conta.
        if (!job.lotesJaProcessados.add(msg.loteId())) {
            log.debug("Resultado duplicado do lote {} (job {}) ignorado", msg.loteId(), msg.jobId());
            return;
        }

        long concluidos = job.lotesConcluidos.incrementAndGet();
        notificarProgresso(job, concluidos);

        if (msg.status() == StatusResultado.ENCONTRADA) {
            // Só a primeira thread (deste ou de outro resultado concorrente) que conseguir essa
            // troca é que publica o CANCELAR e avisa o cliente; as demais, mesmo que também
            // tragam "ENCONTRADA" (não deveria acontecer, mas o código não confia nisso), perdem
            // a corrida e não fazem nada.
            if (job.estado.compareAndSet(Estado.EM_ANDAMENTO, Estado.ENCONTRADA)) {
                job.senhaEncontrada = msg.senha();
                job.workerQueEncontrou = msg.workerId();
                publicarCancelar(job.id);
                notificarSenhaEncontrada(job, msg.senha(), msg.workerId());
            }
        } else if (concluidos >= job.totalLotes) {
            if (job.estado.compareAndSet(Estado.EM_ANDAMENTO, Estado.ESGOTADO)) {
                notificarEspacoEsgotado(job);
            }
        }
    }

    private void publicarCancelar(String jobId) {
        ControleMsg msg = new ControleMsg(TipoControle.CANCELAR, jobId);
        produtor.send(new ProducerRecord<>(Topicos.CONTROLE, jobId, Json.escrever(msg)));
        produtor.flush();
        log.info("CANCELAR publicado para o job {}", jobId);
    }

    private Job buscar(String jobId) throws JobNaoEncontradoException {
        Job job = jobs.get(jobId);
        if (job == null) {
            throw new JobNaoEncontradoException(jobId);
        }
        return job;
    }

    // --- notificação de callbacks, sempre fora da thread que chamou este método ---

    private void notificarProgresso(Job job, long concluidos) {
        notificarTodos(job, cb -> cb.progresso(job.id, concluidos, job.totalLotes));
    }

    private void notificarSenhaEncontrada(Job job, String senha, String workerId) {
        notificarTodos(job, cb -> cb.senhaEncontrada(job.id, senha, workerId));
    }

    private void notificarEspacoEsgotado(Job job) {
        notificarTodos(job, cb -> cb.espacoEsgotado(job.id));
    }

    private void notificarTodos(Job job, AcaoCallback acao) {
        for (ClienteCallback cb : job.callbacks) {
            avisarSemTravar(job, cb, acao);
        }
    }

    private void avisarSemTravar(Job job, ClienteCallback cb, AcaoCallback acao) {
        executorCallbacks.submit(() -> {
            try {
                acao.executar(cb);
            } catch (RemoteException e) {
                log.warn("Callback do job {} falhou (cliente provavelmente caiu): {}", job.id, e.getMessage());
                job.callbacks.remove(cb);
            }
        });
    }

    @FunctionalInterface
    private interface AcaoCallback {
        void executar(ClienteCallback cb) throws RemoteException;
    }
}
