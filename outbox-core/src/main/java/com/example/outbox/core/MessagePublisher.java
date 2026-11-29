package com.example.outbox.core;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

public interface MessagePublisher {

	void publish(OutboxEnvelope envelope, Duration timeout) throws PermanentPublishException;

	/**
	 * Publica o lote em ordem. O padrão chama {@link #publish} e para na primeira falha, sem enviar o
	 * restante: a lista volta mais curta e a última entrada é a falha. Quem envia de verdade em lote
	 * (e o broker aceita o que vem depois de um erro) devolve uma entrada por envelope, inclusive os
	 * sucessos posteriores; o relay só marca o prefixo anterior à primeira falha.
	 */
	default List<PublishAttempt> publishAll(List<OutboxEnvelope> envelopes, Duration timeout) {
		List<PublishAttempt> attempts = new ArrayList<>(envelopes.size());
		for (OutboxEnvelope envelope : envelopes) {
			try {
				publish(envelope, timeout);
				attempts.add(PublishAttempt.ok());
			} catch (Exception e) {
				attempts.add(new PublishAttempt(e));
				break;
			}
		}
		return List.copyOf(attempts);
	}
}
