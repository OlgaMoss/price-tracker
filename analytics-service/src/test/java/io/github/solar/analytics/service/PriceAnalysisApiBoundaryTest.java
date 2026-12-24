package io.github.solar.analytics.service;

import io.github.solar.analytics.kafka.ProductPriceConsumer;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.Test;

import java.lang.classfile.ClassFile;
import java.lang.classfile.constantpool.MethodRefEntry;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;

import static org.assertj.core.api.Assertions.assertThat;

/** Контроль прямых ссылок на перегрузки сервиса в production-байткоде analytics-service. */
class PriceAnalysisApiBoundaryTest {

    /** Учитывает также ссылки на метод из лямбд, не затрагивая старые вызовы из тестового source set. */
    @Test
    void shouldUseCoordinatesOnly_WhenProductionClassesReferenceAnalysis() throws Exception {
        // Given — Gradle компилирует main и test в разные каталоги.
        var service = PriceAnalysisService.class;
        var internal = service.getDeclaredMethod("analyzePrice", ProductPriceMessage.class);
        assertThat(internal.getModifiers() & (Modifier.PUBLIC | Modifier.PROTECTED | Modifier.PRIVATE)).isZero();
        var root = Path.of(service.getProtectionDomain().getCodeSource().getLocation().toURI());
        var callers = new HashSet<String>();
        // When
        try (var files = Files.walk(root)) {
            for (var file : files.filter(p -> p.toString().endsWith(".class")).toList()) {
                var model = ClassFile.of().parse(file);
                for (var entry : model.constantPool()) {
                    if (entry instanceof MethodRefEntry ref && ref.owner().asInternalName().equals(service.getName().replace('.', '/'))
                            && ref.name().equalsString("analyzePrice")) {
                        String caller = model.thisClass().asInternalName();
                        assertThat(ref.typeSymbol().parameterCount()).as("Вызов из %s", caller).isEqualTo(4);
                        callers.add(caller);
                    }
                }
            }
        }
        // Then — проверка не может пройти на пустом наборе классов.
        assertThat(callers).contains(ProductPriceConsumer.class.getName().replace('.', '/'));
    }
}
