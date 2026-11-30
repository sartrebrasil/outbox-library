package com.example.outbox.broker.messaging;

import com.example.outbox.core.OutboxEnvelope;
import com.example.outbox.core.PermanentPublishException;
import com.example.outbox.core.PublishAttempt;
import com.example.messaging.AccessDeniedException;
import com.example.messaging.BatchSendResult;
import com.example.messaging.Capabilities;
import com.example.messaging.DestinationNotFoundException;
import com.example.messaging.MessageSender;
import com.example.messaging.MessageTooLargeException;
import com.example.messaging.MessagingException;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.SendResult;
import com.example.messaging.ThrottledException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Mapeamento do envelope para OutgoingMessage e taxonomia de erro (02 §5.4). */
class MessageSenderPublisherTest {

	private final MessageSender sender = mock(MessageSender.class);
	private final MessageSenderPublisher publisher = new MessageSenderPublisher(sender);

	MessageSenderPublisherTest() {
		semEntregaOrdenada();
	}

	private void semEntregaOrdenada() {
		when(sender.capabilities()).thenReturn(capabilities(false));
	}

	private static Capabilities capabilities(boolean ordered) {
		return new Capabilities(256 * 1024, 10, false, Duration.ZERO, false, ordered, ordered, false);
	}

	@Test
	void enviaCorpoJsonComAggregateIdComoOrderingKeyEMessageIdComoDeduplicationId() throws Exception {
		when(sender.send(any())).thenReturn(new SendResult("id-1"));
		OutboxEnvelope envelope = envelope("pedido-1");

		publisher.publish(envelope, Duration.ofSeconds(5));

		ArgumentCaptor<OutgoingMessage> captor = ArgumentCaptor.forClass(OutgoingMessage.class);
		verify(sender).send(captor.capture());
		OutgoingMessage enviada = captor.getValue();
		assertThat(new String(enviada.body(), StandardCharsets.UTF_8)).isEqualTo(envelope.body());
		assertThat(enviada.contentType()).isEqualTo("application/json");
		assertThat(enviada.orderingKey()).isEqualTo("pedido-1");
		assertThat(enviada.deduplicationId()).isEqualTo(envelope.messageId().toString());
		assertThat(enviada.attributes()).isEmpty();
	}

	@Test
	void aggregateIdInvalidoComoOrderingKeyEhPermanenteSemChamarOSender() {
		assertThatThrownBy(() -> publisher.publish(envelope("pedido 1"), Duration.ofSeconds(5)))
				.isInstanceOf(PermanentPublishException.class);
		verify(sender, never()).send(any());
	}

	@Test
	void mensagemGrandeDemaisEhPermanente() {
		when(sender.send(any())).thenThrow(new MessageTooLargeException("aws", "x", null));

		assertThatThrownBy(() -> publisher.publish(envelope("pedido-1"), Duration.ofSeconds(5)))
				.isInstanceOf(PermanentPublishException.class);
	}

	@Test
	void illegalArgumentDoSenderEhPermanente() {
		when(sender.send(any())).thenThrow(new IllegalArgumentException("FIFO exige orderingKey"));

		assertThatThrownBy(() -> publisher.publish(envelope("pedido-1"), Duration.ofSeconds(5)))
				.isInstanceOf(PermanentPublishException.class);
	}

	@Test
	void demaisFalhasSaoTransitoriasMesmoNaoRetryable() {
		for (RuntimeException falha : new RuntimeException[] {
				new ThrottledException("aws", "x", null),
				new AccessDeniedException("aws", "x", null),
				new DestinationNotFoundException("aws", "x", null),
				new MessagingException("aws", "timeout", null, false),
				new IllegalStateException("sender fechado")}) {
			doThrow(falha).when(sender).send(any());

			assertThatThrownBy(() -> publisher.publish(envelope("pedido-1"), Duration.ofSeconds(5)))
					.isSameAs(falha);
		}
	}

	@Test
	void publishAllDevolveSucessoEFalhaPorIndiceSemUsarSend() {
		when(sender.sendAll(any())).thenReturn(new BatchSendResult(
				Map.of(0, new SendResult("a"), 2, new SendResult("c")),
				Map.of(1, new MessagingException("aws", "timeout", null, false))));

		List<PublishAttempt> attempts = publisher.publishAll(
				List.of(envelope("pedido-1"), envelope("pedido-1"), envelope("pedido-1")), Duration.ofSeconds(5));

		assertThat(attempts).hasSize(3);
		assertThat(attempts.get(0).succeeded()).isTrue();
		assertThat(attempts.get(1).succeeded()).isFalse();
		assertThat(attempts.get(1).failure()).isInstanceOf(MessagingException.class);
		assertThat(attempts.get(1).permanent()).isFalse();
		assertThat(attempts.get(2).succeeded()).isTrue();
		verify(sender, never()).send(any());
	}

	@Test
	void publishAllMensagemGrandeDemaisEhPermanenteNoIndice() {
		when(sender.sendAll(any())).thenReturn(new BatchSendResult(
				Map.of(0, new SendResult("a")),
				Map.of(1, new MessageTooLargeException("aws", "grande", null))));

		List<PublishAttempt> attempts = publisher.publishAll(
				List.of(envelope("pedido-1"), envelope("pedido-1")), Duration.ofSeconds(5));

		assertThat(attempts.get(1).permanent()).isTrue();
		assertThat(attempts.get(1).failure()).isInstanceOf(PermanentPublishException.class);
	}

	@Test
	void publishAllOrderingKeyInvalidaNaoEnviaOLote() {
		List<PublishAttempt> attempts = publisher.publishAll(List.of(envelope("pedido 1")), Duration.ofSeconds(5));

		assertThat(attempts).hasSize(1);
		assertThat(attempts.getFirst().permanent()).isTrue();
		verify(sender, never()).sendAll(any());
	}

	@Test
	void publishAllEmDestinoOrdenadoEnviaUmaAUmaEParaNaPrimeiraFalha() {
		when(sender.capabilities()).thenReturn(capabilities(true));
		when(sender.send(any())).thenReturn(new SendResult("a"))
				.thenThrow(new ThrottledException("aws", "x", null));

		List<PublishAttempt> attempts = publisher.publishAll(
				List.of(envelope("pedido-1"), envelope("pedido-1"), envelope("pedido-1")), Duration.ofSeconds(5));

		assertThat(attempts).hasSize(2);
		assertThat(attempts.get(0).succeeded()).isTrue();
		assertThat(attempts.get(1).succeeded()).isFalse();
		verify(sender, times(2)).send(any());
		verify(sender, never()).sendAll(any());
	}

	@Test
	void publishAllComExcecaoDoSendAllIsolaAMensagemRuimSemCulparAPrimeira() {
		when(sender.sendAll(any())).thenThrow(new IllegalArgumentException("lote inválido"));
		when(sender.send(any())).thenReturn(new SendResult("a")).thenReturn(new SendResult("b"))
				.thenThrow(new IllegalArgumentException("entrada 2 inválida"));

		List<PublishAttempt> attempts = publisher.publishAll(
				List.of(envelope("pedido-1"), envelope("pedido-1"), envelope("pedido-1")), Duration.ofSeconds(5));

		assertThat(attempts).hasSize(3);
		assertThat(attempts.get(0).succeeded()).isTrue();
		assertThat(attempts.get(1).succeeded()).isTrue();
		assertThat(attempts.get(2).permanent()).isTrue();
	}

	@Test
	void publishAllComExcecaoTransitoriaDoSendAllNaoQuarentenaAPrimeira() {
		when(sender.sendAll(any())).thenThrow(new IllegalStateException("sender fechado"));
		when(sender.send(any())).thenThrow(new IllegalStateException("sender fechado"));

		List<PublishAttempt> attempts = publisher.publishAll(
				List.of(envelope("pedido-1"), envelope("pedido-1")), Duration.ofSeconds(5));

		assertThat(attempts).hasSize(1);
		assertThat(attempts.getFirst().permanent()).isFalse();
	}

	@Test
	void publishAllValidacaoEmbrulhadaPeloAdapterEhPermanenteComoNoPublish() {
		when(sender.sendAll(any())).thenReturn(new BatchSendResult(
				Map.of(0, new SendResult("a")),
				Map.of(1, new MessagingException("aws", "texto não UTF-8", new IllegalArgumentException("x"), false))));

		List<PublishAttempt> attempts = publisher.publishAll(
				List.of(envelope("pedido-1"), envelope("pedido-1")), Duration.ofSeconds(5));

		assertThat(attempts.get(1).permanent()).isTrue();
	}

	private static OutboxEnvelope envelope(String aggregateId) {
		return new OutboxEnvelope(UUID.randomUUID(), "Pedido", aggregateId, null, "PedidoCriado",
				Instant.now(), Map.of(), "{}", "pedidos.fifo", 0, "{\"eventType\":\"PedidoCriado\"}");
	}
}
