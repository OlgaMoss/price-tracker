package io.github.solar.parser.client;

import io.github.solar.parser.config.SteamParserProperties;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import org.springframework.web.client.RestClient;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import java.time.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.assertj.core.api.Assertions.*;

/** Проверяет узкую классификацию транспортных причин без внешней сети и реальных задержек. */
class SteamTransportRetryTest {
 /** Временная причина повторяется; постоянная передаётся без потери цепочки. */
 @ParameterizedTest @MethodSource("failures")
 void shouldRetryOnlyConfirmedTransportFailures_WhenRequestFails(Throwable cause, boolean retry) {
  // Given — первые запросы падают в transport, успешное тело доступно на третьей попытке
  var calls=new AtomicInteger(); var now=new AtomicLong();
  var rest=RestClient.builder().requestFactory((uri,method)->{
   int attempt=calls.incrementAndGet();
   if(attempt<3) { if(cause instanceof java.io.IOException io) throw io; throw (RuntimeException) cause; }
   var request=new MockClientHttpRequest(method,uri);
   request.setResponse(new MockClientHttpResponse("ok".getBytes(),200));return request;
  }).build();
  var executor=new SteamHttpRetryExecutor(rest,new SteamParserProperties(),d->now.addAndGet(d.toNanos()),now::get,()->0,Clock.systemUTC());
  // When — один прикладной вызов
  if(retry) {
   // Then — временный отказ повторён ровно дважды
   assertThat(executor.get("http://local.invalid/",220)).isEqualTo("ok");assertThat(calls.get()).isEqualTo(3);
  } else {
   // Then — неизвестные и TLS причины не повторяются
   assertThatThrownBy(()->executor.get("http://local.invalid/",220)).satisfies(error->{if(cause instanceof java.io.IOException) assertThat(error).hasCause(cause);else assertThat(error).isSameAs(cause);});
   assertThat(calls.get()).isEqualTo(1);
  }
 }
 static Stream<Arguments> failures() {
  return Stream.of(
   Arguments.of(new java.net.ConnectException("Connection refused"),true),
   Arguments.of(new java.net.SocketException("Connection reset"),true),
   Arguments.of(new java.io.EOFException("EOF"),true),
   Arguments.of(new java.net.UnknownHostException("temporary DNS"),true),
   Arguments.of(new java.net.http.HttpConnectTimeoutException("connect"),true),
   Arguments.of(new java.net.http.HttpTimeoutException("read"),true),
   Arguments.of(new java.net.SocketTimeoutException("read"),true),
   Arguments.of(new java.io.IOException("closed"),false),
   Arguments.of(new org.springframework.web.client.RestClientException("unclassified"),false),
   Arguments.of(new IllegalArgumentException("URI"),false),
   Arguments.of(new java.net.SocketException("other"),false),
   Arguments.of(new javax.net.ssl.SSLHandshakeException("certificate"),false),
   Arguments.of(new javax.net.ssl.SSLPeerUnverifiedException("hostname"),false),
   Arguments.of(new java.io.IOException(new javax.net.ssl.SSLException(new java.io.EOFException())),false));
 }
 /** Проверяет предел попыток и сохранение последней транспортной причины. */
 @org.junit.jupiter.api.Test
 void shouldPreserveLastCause_WhenTransportRetriesAreExhausted() {
  // Given — каждая попытка возвращает собственную причину
  var calls=new AtomicInteger();var now=new AtomicLong();var last=new java.util.concurrent.atomic.AtomicReference<java.io.IOException>();
  var rest=RestClient.builder().requestFactory((uri,method)->{var e=new java.io.EOFException("attempt-"+calls.incrementAndGet());last.set(e);throw e;}).build();
  var ex=new SteamHttpRetryExecutor(rest,new SteamParserProperties(),d->now.addAndGet(d.toNanos()),now::get,()->0,Clock.systemUTC());
  // When / Then — не более трёх вызовов, последняя причина не заменена
  var failure=catchThrowable(()->ex.get("http://local.invalid/",220));assertThat(calls.get()).isEqualTo(3);assertThat(failure).hasCause(last.get());
 }
}
