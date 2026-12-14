package br.edu.utfpr.quebrasenhas.coordenador;

import br.edu.utfpr.quebrasenhas.common.Algoritmo;
import br.edu.utfpr.quebrasenhas.common.Estado;
import br.edu.utfpr.quebrasenhas.common.rmi.ClienteCallback;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Estado de um job de quebra de senha, do ponto de vista do coordenador.
 * <p>
 * Esta classe é compartilhada por três tipos de thread ao mesmo tempo: a
 * thread RMI que atendeu {@code submeterJob} (dona do objeto), as chamadas
 * RMI concorrentes de {@code consultarStatus}/{@code registrarCallback} (uma
 * por cliente), e a thread única que consome {@code resultados}. Por isso
 * todo campo que muda depois da criação é de um tipo atômico ou concorrente:
 * <ul>
 *   <li>{@link #estado} — {@code compareAndSet} garante que só uma dessas
 *       chamadas "vence" a transição para fora de {@link Estado#EM_ANDAMENTO}
 *       (ver {@link ConsumidorResultados});</li>
 *   <li>{@link #lotesConcluidos} — incrementado por {@code incrementAndGet},
 *       sem precisar de lock, mesmo com vários lotes concluindo ao mesmo
 *       tempo;</li>
 *   <li>{@link #lotesJaProcessados} — um conjunto concorrente que registra
 *       os {@code loteId} já contados, para ignorar um resultado duplicado
 *       (reentregue pelo Kafka depois da queda de um worker) sem contá-lo
 *       duas vezes;</li>
 *   <li>{@link #callbacks} — {@code CopyOnWriteArrayList}, porque é lida
 *       (iterada) a cada notificação e escrita raramente (um
 *       {@code registrarCallback} por cliente).</li>
 * </ul>
 */
public class Job {

    public final String id;
    public final String hash;
    public final Algoritmo algoritmo;
    public final String alfabeto;
    public final int tamMin;
    public final int tamMax;
    public final long totalLotes;
    public final long criadoEmMs = System.currentTimeMillis();

    public final AtomicReference<Estado> estado = new AtomicReference<>(Estado.EM_ANDAMENTO);
    public final AtomicLong lotesConcluidos = new AtomicLong(0);
    public final Set<Integer> lotesJaProcessados = ConcurrentHashMap.newKeySet();
    public final List<ClienteCallback> callbacks = new CopyOnWriteArrayList<>();

    /** Só é escrita pela thread que vence o {@code compareAndSet} para {@link Estado#ENCONTRADA}. */
    public volatile String senhaEncontrada;

    /** Idem: id do worker que achou a senha, para um cliente que registra o callback depois do fim. */
    public volatile String workerQueEncontrou;

    public Job(String id, String hash, Algoritmo algoritmo, String alfabeto, int tamMin, int tamMax, long totalLotes) {
        this.id = id;
        this.hash = hash;
        this.algoritmo = algoritmo;
        this.alfabeto = alfabeto;
        this.tamMin = tamMin;
        this.tamMax = tamMax;
        this.totalLotes = totalLotes;
    }
}
