package io.github.solar.parser.client;
import io.github.solar.parser.config.SteamParserProperties;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import static org.assertj.core.api.Assertions.*;
/** Проверяет отклонение некорректной конфигурации до отправки HTTP. */
class SteamRetryConfigurationTest {
 /** Неверные Duration, attempts, jitter и multiplier не допускаются. */
 @ParameterizedTest @ValueSource(strings={"zero","negative","overflow","attempts","multiplier","nan","jitter","jitter-negative","budget","connect","cap","precision"})
 void shouldRejectInvalidConfiguration_WhenLimitsAreInconsistent(String invalid) {
  // Given
  var p=new SteamParserProperties();
  switch(invalid) {
   case "zero" -> p.getHttp().setReadTimeout(Duration.ZERO);
   case "negative" -> p.getRetry().setInitialBackoff(Duration.ofMillis(-1));
   case "overflow" -> p.getRetry().setMaxElapsedTime(Duration.ofSeconds(Long.MAX_VALUE));
   case "attempts" -> p.getRetry().setMaxAttempts(0);
   case "multiplier" -> p.getRetry().setMultiplier(0.5);
   case "nan" -> p.getRetry().setMultiplier(Double.NaN);
   case "jitter" -> p.getRetry().setJitterFactor(1.1);
   case "jitter-negative" -> p.getRetry().setJitterFactor(-0.1);
   case "budget" -> p.getRetry().setMaxElapsedTime(Duration.ofSeconds(1));
   case "connect" -> p.getHttp().setConnectTimeout(Duration.ofSeconds(6));
   case "cap" -> p.getRetry().setMaxBackoff(Duration.ofMillis(1));
   case "precision" -> p.getRetry().setInitialBackoff(Duration.ofNanos(1));
  }
  // When / Then
  assertThatThrownBy(()->SteamHttpRetryExecutor.validate(p)).isInstanceOfAny(IllegalArgumentException.class, ArithmeticException.class);
 }
}
