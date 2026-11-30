package com.example.outbox.broker.messaging;

import com.example.outbox.core.MessagePublisher;
import com.example.outbox.core.OutboxEnvelope;
import com.example.outbox.core.PermanentPublishException;
import com.example.outbox.core.PublishAttempt;
import com.example.messaging.BatchSendResult;
import com.example.messaging.MessageSender;
import com.example.messaging.MessageTooLargeException;
import com.example.messaging.MessagingException;
import com.example.messaging.OutgoingMessage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * {@link MessagePublisher} sobre um {@link MessageSender} da messaging-library (SQS, SNS,
 * Pub/Sub, Service Bus, JMS...). Uma instância publica no único destino do sender;
 * destinos diferentes usam instâncias diferentes, cada uma registrada sob sua própria
 * chave no mapa de publishers do {@code OutboxRelay} (02 §4.2.3).
 *
 * <p>{@code orderingKey = aggregateId} e {@code deduplicationId = messageId}: em SQS/SNS
 * FIFO viram {@code MessageGroupId}/{@code MessageDeduplicationId}. O sender é da
 * aplicação: este publisher não o fecha.
 *
 * <p>Só tamanho e validação da mensagem são permanentes. Todo o resto é transitório,
 * inclusive {@code retryable = false}: o SDK da AWS marca timeout assim, e permissão ou
 * destino ausente se corrigem na configuração sem perder a mensagem (02 §5.4).
 *
 * <p>{@link #publishAll} usa {@link MessageSender#sendAll} só em destino sem entrega ordenada
 * ({@code capabilities().orderedDelivery()}). O broker processa as entradas em separado, então uma
 * falha no meio pode já ter aceitado as seguintes: a deduplicação evita a duplicata mas não
 * devolve a ordem. Em destino ordenado o lote vai uma mensagem por vez e para na primeira falha.
 */
public final class MessageSenderPublisher implements MessagePublisher {

	private final MessageSender sender;

	public MessageSenderPublisher(MessageSender sender) {
		this.sender = sender;
	}

	// shortcut: timeout ignorado, vale o do cliente nativo do sender; usar quando MessageSender aceitar prazo
	@Override
	public void publish(OutboxEnvelope envelope, Duration timeout) throws PermanentPublishException {
		try {
			sender.send(outgoing(envelope));
		} catch (MessageTooLargeException | IllegalArgumentException e) {
			throw new PermanentPublishException(e.getMessage(), e);
		}
	}

	@Override
	public List<PublishAttempt> publishAll(List<OutboxEnvelope> envelopes, Duration timeout) {
		// sendAll não é atômico e segue enviando depois de uma falha: num destino ordenado isso põe a mensagem
		// seguinte no broker antes da que falhou. Aí envia uma a uma e para na primeira falha.
		if (sender.capabilities().orderedDelivery()) {
			return MessagePublisher.super.publishAll(envelopes, timeout);
		}
		List<OutgoingMessage> built = new ArrayList<>(envelopes.size());
		PublishAttempt buildFailure = null;
		for (OutboxEnvelope envelope : envelopes) {
			try {
				built.add(outgoing(envelope));
			} catch (MessageTooLargeException | IllegalArgumentException e) {
				buildFailure = new PublishAttempt(new PermanentPublishException(e.getMessage(), e));
				break;
			}
		}
		List<PublishAttempt> attempts = new ArrayList<>(envelopes.size());
		if (!built.isEmpty()) {
			BatchSendResult batch;
			try {
				batch = sender.sendAll(built);
			} catch (RuntimeException e) {
				// não dá para culpar a posição 0: reenvia uma a uma, que isola a mensagem ruim (a reentrega é
				// coberta pelo deduplicationId) e classifica cada erro como publish() faz
				return MessagePublisher.super.publishAll(envelopes, timeout);
			}
			for (int i = 0; i < built.size(); i++) {
				MessagingException failure = batch.failures().get(i);
				if (failure == null) {
					attempts.add(PublishAttempt.ok());
				} else if (failure instanceof MessageTooLargeException || failure.getCause() instanceof IllegalArgumentException) {
					// o adapter embrulha a validação inválida num MessagingException; publish() a trata como permanente
					attempts.add(new PublishAttempt(new PermanentPublishException(failure.getMessage(), failure)));
				} else {
					attempts.add(new PublishAttempt(failure));
				}
			}
		}
		if (buildFailure != null) {
			attempts.add(buildFailure);
		}
		return List.copyOf(attempts);
	}

	private static OutgoingMessage outgoing(OutboxEnvelope envelope) {
		return new OutgoingMessage(envelope.body().getBytes(StandardCharsets.UTF_8), null,
				"application/json", envelope.aggregateId(), envelope.messageId().toString(), null, null);
	}
}
