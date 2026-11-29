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
 * <p>{@link #publishAll} usa {@link MessageSender#sendAll}. O broker processa as entradas
 * em separado, então uma falha no meio pode já ter aceitado as seguintes. O resultado traz
 * uma entrada por envelope enviado; o relay só grava o prefixo anterior à primeira falha
 * e a reentrega (o {@code deduplicationId} é o {@code messageId}) cobre o que o broker já
 * aceitou.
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
			} catch (MessageTooLargeException | IllegalArgumentException e) {
				attempts.add(new PublishAttempt(new PermanentPublishException(e.getMessage(), e)));
				return List.copyOf(attempts);
			} catch (RuntimeException e) {
				attempts.add(new PublishAttempt(e));
				return List.copyOf(attempts);
			}
			for (int i = 0; i < built.size(); i++) {
				MessagingException failure = batch.failures().get(i);
				if (failure == null) {
					attempts.add(PublishAttempt.ok());
				} else if (failure instanceof MessageTooLargeException tooLarge) {
					attempts.add(new PublishAttempt(new PermanentPublishException(tooLarge.getMessage(), tooLarge)));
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
