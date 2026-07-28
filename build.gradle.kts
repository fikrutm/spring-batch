plugins {
    id("org.springframework.boot") version "3.3.4"
    id("io.spring.dependency-management") version "1.1.6"
    kotlin("jvm") version "1.9.25"
    kotlin("plugin.spring") version "1.9.25"
}

group = "com.example"
version = "1.0.0"

java {
    sourceCompatibility = JavaVersion.VERSION_17
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-batch")
    implementation("org.springframework:spring-oxm")

    // JAXB runtime (jakarta namespace) needed for XML <-> Person marshalling
    implementation("org.glassfish.jaxb:jaxb-runtime")

    implementation("org.jetbrains.kotlin:kotlin-reflect")

    // In-memory DB used only to host the Spring Batch metadata tables (job repository)
    runtimeOnly("com.h2database:h2")

    // Optional: only needed if you use application-postgres.yml.example to test
    // against a real, persistent database instead of the in-memory H2 default.
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.batch:spring-batch-test")
    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
}

kotlin {
    compilerOptions {
        freeCompilerArgs.addAll("-Xjsr305=strict")
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
    }
}

tasks.withType<Test> {
    useJUnitPlatform()
}
