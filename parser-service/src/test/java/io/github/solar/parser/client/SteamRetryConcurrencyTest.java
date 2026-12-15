package io.github.solar.parser.client;

import io.github.solar.parser.config.SteamParserProperties;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.web.client.RestClient;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import java.time.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/** Проверяет сериализацию HTTP, общий cooldown и освобождение lock на реальных потоках. */
@Timeout(10)
class SteamRetryConcurrencyTest {
 /** Второй поток соблюдает cooldown; исключение или interruption не оставляет захваченный lock. */
 @ParameterizedTest @ValueSource(strings={"complete","interrupt-holder","interrupt-waiter"})
 void shouldSerializeAndReleaseLock_WhenConcurrentCallsMeetCooldown(String mode) throws Exception {
  // Given — первая последняя попытка устанавливает cooldown, ожидание следующего вызова управляется latch
  var p=new SteamParserProperties();p.getRetry().setMaxAttempts(1);
  var time=new AtomicLong();var calls=new AtomicInteger();var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
  var sentAt=new CopyOnWriteArrayList<Long>();
  var rest=RestClient.builder().requestFactory((uri,method)->{
   sentAt.add(time.get());int n=calls.incrementAndGet();var request=new MockClientHttpRequest(method,uri);
   var response=new MockClientHttpResponse("ok".getBytes(),n==1?429:200);
   if(n==1)response.getHeaders().set("Retry-After","10");request.setResponse(response);return request;
  }).build();
  var ex=new SteamHttpRetryExecutor(rest,p,d->{entered.countDown();if(!release.await(3,TimeUnit.SECONDS))throw new AssertionError("wait not released");time.addAndGet(d.toNanos());},time::get,()->0,Clock.systemUTC());
  assertThatThrownBy(()->ex.get("http://local.invalid/",220)).isInstanceOf(org.springframework.web.client.RestClientResponseException.class);
  var first=new FutureTask<Outcome>(() -> call(ex));var second=new FutureTask<Outcome>(() -> call(ex));
  var holder=new Thread(first,"cooldown-holder");var waiter=new Thread(second,"lock-waiter");
  holder.start();
  try {
   assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();waiter.start();
   await().atMost(Duration.ofSeconds(2)).until(()->waiter.getState()==Thread.State.TIMED_WAITING);
   assertThat(calls.get()).isEqualTo(1);
   // When — завершаем ожидание либо прерываем один из потоков на установленной границе
   if(mode.equals("interrupt-holder")) {holder.interrupt();assertInterrupted(first.get(2,TimeUnit.SECONDS));}
   if(mode.equals("interrupt-waiter")) {waiter.interrupt();assertInterrupted(second.get(2,TimeUnit.SECONDS));}
   release.countDown();
   if(!mode.equals("interrupt-holder"))assertThat(first.get(2,TimeUnit.SECONDS).failure()).isNull();
   if(!mode.equals("interrupt-waiter"))assertThat(second.get(2,TimeUnit.SECONDS).failure()).isNull();
   // Then — никаких запросов до notBefore; ещё один поток может получить освобождённый lock
   try(var workers=Executors.newVirtualThreadPerTaskExecutor()) {
    assertThat(workers.submit(()->ex.get("http://local.invalid/",730)).get(2,TimeUnit.SECONDS)).isEqualTo("ok");
   }
   assertThat(sentAt.subList(1,sentAt.size())).allSatisfy(t->assertThat(t).isGreaterThanOrEqualTo(Duration.ofSeconds(10).toNanos()));
   assertThat(calls.get()).isEqualTo(mode.equals("complete")?4:3);
  } finally {release.countDown();holder.interrupt();waiter.interrupt();holder.join(2000);waiter.join(2000);}
 }
 private static Outcome call(SteamHttpRetryExecutor ex) {
  Throwable failure=catchThrowable(()->ex.get("http://local.invalid/",570));return new Outcome(failure,Thread.currentThread().isInterrupted());
 }
 private static void assertInterrupted(Outcome result) {
  assertThat(result.interrupted()).isTrue();assertThat(result.failure()).hasCauseInstanceOf(InterruptedException.class);
  assertThat(result.failure()).isNotInstanceOf(io.github.solar.parser.exception.SteamRateLimitedException.class);
 }
 /** Наблюдаемые ошибка и interrupt flag рабочего потока. */
 private record Outcome(Throwable failure,boolean interrupted) {}
}
