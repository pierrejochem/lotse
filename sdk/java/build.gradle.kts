plugins {
    `java-library`
    `maven-publish`
}

group = "dev.lotse"
version = "0.5.0"

repositories {
    mavenCentral()
}

// zstd, LZ4 and snappy batches (ADR 0061, ADR 0162): optional. Published as the feature `compression`, so a
// build that wants it asks for it (Gradle: `requireCapability("dev.lotse:lotse-client-compression")`; Maven: the
// three artifacts below, which the POM lists as optional). Without them the client works, and refuses such
// batches with an error that names the missing library. gzip comes from the JDK and needs nothing.
java {
    registerFeature("compression") {
        usingSourceSet(sourceSets["main"])
    }
    // Maven Central asks for both (ADR 0142); GitHub Packages takes them too.
    withSourcesJar()
    withJavadocJar()
}

val zstdJni = "com.github.luben:zstd-jni:1.6.0-1"
// The maintained fork of lz4-java, with the fixes for CVE-2025-12183 and CVE-2025-66566.
val lz4Java = "at.yawk.lz4:lz4-java:1.14.1"
// Snappy as Kafka's Java client uses it; raw blocks and the xerial framing are read by Codecs itself.
val snappyJava = "org.xerial.snappy:snappy-java:1.1.10.12"

dependencies {
    // Nothing else: the client uses the JDK only.
    "compressionImplementation"(zstdJni)
    "compressionImplementation"(lz4Java)
    "compressionImplementation"(snappyJava)
    testImplementation(zstdJni)
    testImplementation(lz4Java)
    testImplementation(snappyJava)
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 17
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

tasks.withType<Javadoc>().configureEach {
    (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:all,-missing", "-quiet")
}

tasks.withType<Test>().configureEach {
    // The golden vectors live next to the Rust code that writes them.
    systemProperty("lotse.conformance", rootDir.resolve("../conformance").canonicalPath)
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

tasks.test {
    useJUnitPlatform { excludeTags("without-codecs") }
}

// The same tests' classes with the codec libraries left out, as a user without them runs the client.
val testWithoutCodecs by tasks.registering(Test::class) {
    description = "Runs the tests tagged without-codecs with zstd-jni, lz4-java and snappy-java off the class path."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath.filter {
        !it.name.startsWith("zstd-jni") && !it.name.startsWith("lz4-java") && !it.name.startsWith("snappy-java")
    }
    useJUnitPlatform { includeTags("without-codecs") }
}

// Examples (src/examples): programs to run against a cluster, compiled by `check` so they keep up with the API.
val examples: SourceSet by sourceSets.creating {
    compileClasspath += sourceSets.main.get().output + sourceSets.main.get().compileClasspath
    runtimeClasspath += output + compileClasspath
}

tasks.check {
    dependsOn(testWithoutCodecs, tasks.named(examples.classesTaskName))
}

// Release packages (ADR 0142): the same bytes from the same commit, so two builds can be compared.
tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
            artifactId = "lotse-client"
            pom {
                name = "Lotse client"
                description = "Java client for Lotse, a message broker with reliable queues and persistent streams."
                url = "https://github.com/pierrejochem/lotse"
                licenses {
                    license {
                        name = "Apache-2.0"
                        url = "https://www.apache.org/licenses/LICENSE-2.0"
                    }
                }
                developers {
                    developer {
                        id = "pierrejochem"
                        name = "Pierre Jochem"
                    }
                }
                scm {
                    url = "https://github.com/pierrejochem/lotse"
                    connection = "scm:git:https://github.com/pierrejochem/lotse.git"
                }
            }
        }
    }
    repositories {
        maven {
            name = "GitHubPackages"
            url = uri("https://maven.pkg.github.com/pierrejochem/lotse")
            credentials {
                username = System.getenv("GITHUB_ACTOR")
                password = System.getenv("GITHUB_TOKEN")
            }
        }
    }
}
