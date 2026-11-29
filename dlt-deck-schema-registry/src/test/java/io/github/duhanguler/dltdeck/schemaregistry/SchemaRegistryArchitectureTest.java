package io.github.duhanguler.dltdeck.schemaregistry;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * Architectural guardrails for {@code dlt-deck-schema-registry}:
 * zero Confluent SDK bloat, zero Jackson 2 source imports (Jackson 3 only), zero ThreadLocal, zero WebMvcConfigurer.
 */
@AnalyzeClasses(
        packages = "io.github.duhanguler.dltdeck.schemaregistry",
        importOptions = ImportOption.DoNotIncludeTests.class)
class SchemaRegistryArchitectureTest {

    @ArchTest
    static final ArchRule zeroConfluentSdkDependencies = noClasses()
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("io.confluent..");

    @ArchTest
    static final ArchRule zeroJackson2SourceImports = noClasses()
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("com.fasterxml.jackson..");

    @ArchTest
    static final ArchRule zeroThreadLocalOrWebMvcConfigurer = noClasses()
            .should()
            .dependOnClassesThat()
            .haveFullyQualifiedName(ThreadLocal.class.getName())
            .orShould()
            .dependOnClassesThat()
            .haveSimpleName("WebMvcConfigurer");
}
