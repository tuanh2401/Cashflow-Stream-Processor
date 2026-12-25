package com.cashflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class HarnessComplianceTest {

    private static final Path ROOT = Path.of("").toAbsolutePath();

    private static final Pattern SECRET_LINE_PATTERN = Pattern.compile(
            "(?i)^\\s*[\\w.-]*(?:password|secret|api[-_]?key|token)\\s*:\\s*(.*)$"
    );
    private static final Pattern URL_PASSWORD_PATTERN = Pattern.compile(
            "(?i)\\bpassword\\s*=\\s*([^;'\"\\s]+)"
    );
    private static final Pattern SAFE_SECRET_PLACEHOLDER_PATTERN = Pattern.compile(
            "^['\"]?\\$\\{[A-Z0-9_]+:?\\}['\"]?$"
    );
    private static final Pattern LOCAL_PATH_PATTERN = Pattern.compile(
            "(?i)(file:/{1,3}|(?<![A-Za-z0-9_])[A-Z]:[/\\\\](?!\\s|$)|/(?:Users|home)/[A-Za-z0-9._-]+/)"
    );
    private static final Pattern ENTITY_ANNOTATION_PATTERN = Pattern.compile(
            "(?:@jakarta\\.persistence\\.Entity\\b|@Entity\\b)"
    );
    private static final Pattern LOMBOK_DATA_PATTERN = Pattern.compile(
            "(?:@lombok\\.Data\\b|@Data\\b|import\\s+lombok\\.Data\\s*;)"
    );
    private static final Pattern VALUE_COLON_DEFAULT_PATTERN = Pattern.compile(
            "@Value\\s*\\(\\s*(?:value\\s*=\\s*)?\"[^\"]*\\$\\{[^\"}]+:[^\"]*\\}[^\"]*\""
    );
    private static final Pattern KAFKA_LISTENER_COLON_DEFAULT_PATTERN = Pattern.compile(
            "(?s)@KafkaListener\\s*\\([^)]*\\$\\{[^\"}]+:[^\"]*\\}[^)]*\\)"
    );
    private static final Pattern EXERCISE_V3_PATTERN = Pattern.compile(
            "(?i)(cashflow[-_]?v3|com\\.cashflow\\.v3|/api/v3/|\\bCashFlow\\s+V3\\b)"
    );
    private static final Pattern EXERCISE_COUPLING_PATTERN = Pattern.compile(
            "(?i)(\\b8082\\b|\\b8080\\b|\\bSQL2025\\b|\\bcashflow_db\\b|\\bcashflow_v3_db\\b)"
    );

    @Test
    void agentsMarkdownFiles_haveValidFrontmatterScopedGlobsRuleIdsAndZeroExerciseCoupling() throws IOException {
        Path agentsDir = ROOT.resolve(".agents");
        Path rulesDir = agentsDir.resolve("rules");
        assertThat(agentsDir).isDirectory();
        assertThat(rulesDir).isDirectory();

        List<Path> markdownFiles;
        try (Stream<Path> walk = Files.walk(agentsDir)) {
            markdownFiles = walk.filter(p -> p.toString().endsWith(".md")).sorted().toList();
        }
        assertThat(markdownFiles).isNotEmpty();

        for (Path file : markdownFiles) {
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            List<String> frontmatter = extractFrontmatter(lines);
            assertThat(frontmatter)
                    .as("Valid column-1 YAML frontmatter required in %s", ROOT.relativize(file))
                    .isNotEmpty();
            if (file.getParent().equals(rulesDir)) {
                assertThat(hasGlobsInFrontmatter(frontmatter))
                        .as("Rule file %s must declare globs inside YAML frontmatter", ROOT.relativize(file))
                        .isTrue();
                String rawRule = String.join("\n", lines);
                assertThat(EXERCISE_COUPLING_PATTERN.matcher(rawRule).find())
                        .as("Rule file %s must stay project-agnostic (no hardcoded 8082/8080/SQL2025/cashflow_db)",
                                ROOT.relativize(file))
                        .isFalse();
            }
        }

        // AGENTS.md must also stay free of hardcoded exercise runtime literals
        String agentsMd = Files.readString(ROOT.resolve("AGENTS.md"), StandardCharsets.UTF_8);
        assertThat(EXERCISE_COUPLING_PATTERN.matcher(agentsMd).find())
                .as("AGENTS.md must delegate project runtime literals to specs/PLAN.md")
                .isFalse();

        List<Path> ruleFiles;
        try (Stream<Path> walk = Files.walk(rulesDir)) {
            ruleFiles = walk.filter(p -> p.toString().endsWith(".md")).sorted().toList();
        }
        assertThat(ruleFiles).hasSize(5);

        StringBuilder allRulesText = new StringBuilder();
        for (Path ruleFile : ruleFiles) {
            allRulesText.append(Files.readString(ruleFile, StandardCharsets.UTF_8)).append('\n');
        }
        assertThat(allRulesText.toString())
                .contains("TDD-01")
                .contains("JPA-01")
                .contains("KFK-01")
                .contains("CON-01")
                .contains("SEC-01");
    }

    @Test
    void applicationYamlProfiles_complyWithKafkaJpaAndSecretHygieneRules() throws IOException {
        Path resourcesDir = ROOT.resolve("src/main/resources");
        List<Path> yamlFiles;
        try (Stream<Path> list = Files.list(resourcesDir)) {
            yamlFiles = list
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().matches("application.*\\.yml"))
                    .sorted()
                    .toList();
        }
        assertThat(yamlFiles).isNotEmpty();

        for (Path yamlFile : yamlFiles) {
            List<String> lines = Files.readAllLines(yamlFile, StandardCharsets.UTF_8);
            assertThat(findSecretViolations(lines))
                    .as("Secret hygiene violation in %s", ROOT.relativize(yamlFile))
                    .isEmpty();
        }

        List<String> primaryLines = Files.readAllLines(resourcesDir.resolve("application.yml"), StandardCharsets.UTF_8);
        assertThat(findKafkaAndJpaYamlViolations(primaryLines)).isEmpty();
    }

    @Test
    void productionJavaSources_complyWithJpaEntitySafetyFailFastAnnotationsAndNamingRules() throws IOException {
        List<Path> mainJavaFiles;
        try (Stream<Path> walk = Files.walk(ROOT.resolve("src/main/java"))) {
            mainJavaFiles = walk.filter(p -> p.toString().endsWith(".java")).sorted().toList();
        }
        assertThat(mainJavaFiles).isNotEmpty();

        for (Path javaFile : mainJavaFiles) {
            String raw = Files.readString(javaFile, StandardCharsets.UTF_8);
            assertThat(hasEntityWithLombokData(raw))
                    .as("JPA @Entity must not use Lombok @Data: %s", ROOT.relativize(javaFile))
                    .isFalse();
            assertThat(hasHiddenAnnotationDefault(raw))
                    .as("Spring @Value/@KafkaListener must not hide :default fallbacks in %s", ROOT.relativize(javaFile))
                    .isFalse();
            assertThat(EXERCISE_V3_PATTERN.matcher(raw).find())
                    .as("Production Java source must not leak exercise v3 naming: %s", ROOT.relativize(javaFile))
                    .isFalse();
        }
    }

    @Test
    void docsConfigAndSchema_areSynchronizedWithZeroLocalPathsAndZeroExerciseV3Leakage() throws IOException {
        List<String> yamlLines = Files.readAllLines(
                ROOT.resolve("src/main/resources/application.yml"), StandardCharsets.UTF_8);
        String activeYaml = stripYamlComments(yamlLines);
        String readme = Files.readString(ROOT.resolve("README.md"), StandardCharsets.UTF_8);
        String plan = Files.readString(ROOT.resolve("specs/PLAN.md"), StandardCharsets.UTF_8);

        Matcher portMatcher = Pattern.compile("(?m)^\\s*port\\s*:\\s*['\"]?\\$\\{SERVER_PORT:(\\d+)\\}['\"]?\\s*$")
                .matcher(activeYaml);
        assertThat(portMatcher.find()).as("application.yml must declare server.port via SERVER_PORT").isTrue();
        String configuredPort = portMatcher.group(1);

        assertThat(readme).contains("localhost:" + configuredPort);
        assertThat(plan).contains("localhost:" + configuredPort);
        if (!"8080".equals(configuredPort)) {
            assertThat(readme).doesNotContain("localhost:8080");
            assertThat(plan).doesNotContain("localhost:8080");
        }

        Matcher groupMatcher = Pattern.compile("(?m)^\\s*group-id\\s*:\\s*['\"]?([^\\s'\"]+)['\"]?\\s*$")
                .matcher(activeYaml);
        assertThat(groupMatcher.find()).isTrue();
        String consumerGroup = groupMatcher.group(1);
        assertThat(readme).contains(consumerGroup);
        assertThat(plan).contains(consumerGroup);

        Matcher topicMatcher = Pattern.compile("(?m)^\\s*transactions\\s*:\\s*['\"]?([^\\s'\"]+)['\"]?\\s*$")
                .matcher(activeYaml);
        assertThat(topicMatcher.find()).isTrue();
        String txTopic = topicMatcher.group(1);
        assertThat(readme).contains(txTopic);
        assertThat(plan).contains(txTopic);

        List<Path> checkedFiles = new ArrayList<>(List.of(
                ROOT.resolve("README.md"),
                ROOT.resolve("AGENTS.md"),
                ROOT.resolve("specs/PLAN.md"),
                ROOT.resolve("specs/hvt-post-audit.md"),
                ROOT.resolve("src/main/resources/application.yml"),
                ROOT.resolve("src/main/resources/schema.sql"),
                ROOT.resolve("docker-compose.yml"),
                ROOT.resolve("pom.xml")
        ));
        try (Stream<Path> walk = Files.walk(ROOT.resolve(".agents"))) {
            walk.filter(p -> p.toString().endsWith(".md")).sorted().forEach(checkedFiles::add);
        }

        for (Path file : checkedFiles) {
            String content = Files.readString(file, StandardCharsets.UTF_8);
            assertThat(hasLocalAbsolutePath(content))
                    .as("File %s must not contain local machine absolute paths", ROOT.relativize(file))
                    .isFalse();
            assertThat(EXERCISE_V3_PATTERN.matcher(content).find())
                    .as("File %s must not leak exercise v3 naming", ROOT.relativize(file))
                    .isFalse();
        }

        assertThat(ROOT.resolve("scripts/verify-harness.ps1")).isRegularFile();
    }

    @Test
    void complianceCheckers_catchTrickyBypassAttemptsAndAvoidFalsePositives() {
        // YAML comment bypasses: acks: 1 # fast, commented-out acks: all, commented hibernate.jdbc.batch_size
        assertThat(findKafkaAndJpaYamlViolations(List.of(
                "  acks: 1 # fast",
                "  # acks: all",
                "  enable.idempotence: true",
                "  value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer",
                "  enable-auto-commit: false",
                "  open-in-view: false",
                "  ddl-auto: none",
                "  url: jdbc:sqlserver://localhost;useBulkCopyForBatchInsert=true"
        ))).hasSize(2); // catches both acks: 1 and missing active acks: all

        // Comment mentioning hibernate.jdbc.batch_size must NOT false-positive
        assertThat(findKafkaAndJpaYamlViolations(List.of(
                "  acks: all # safe",
                "  enable.idempotence: true",
                "  value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer",
                "  enable-auto-commit: false",
                "  open-in-view: false",
                "  ddl-auto: none",
                "  # do not set hibernate.jdbc.batch_size",
                "  url: jdbc:sqlserver://localhost;useBulkCopyForBatchInsert=true"
        ))).isEmpty();

        // Secret checks: space fallback "${DB_PASSWORD: }", URL embedded password, secret key -> caught;
        // "${DB_PASSWORD:}", "${DB_PASSWORD}", "\"${DB_PASSWORD:}\"" -> allowed
        assertThat(findSecretViolations(List.of("    password: ${DB_PASSWORD: }"))).hasSize(1);
        assertThat(findSecretViolations(List.of("    url: jdbc:sqlserver://host;password=Leak123;"))).hasSize(1);
        assertThat(findSecretViolations(List.of("    api-key: hardcoded-key"))).hasSize(1);
        assertThat(findSecretViolations(List.of(
                "    password: ${DB_PASSWORD:}",
                "    db-password: \"${DB_PASSWORD:}\"",
                "    token: ${API_TOKEN}",
                "    # password: example-comment"
        ))).isEmpty();

        // Java checks: FQN @jakarta.persistence.Entity + @Data caught; @EntityScan + @DataSource & comments ignored
        assertThat(hasEntityWithLombokData("@jakarta.persistence.Entity @Data class Bad {}")).isTrue();
        assertThat(hasEntityWithLombokData("@Entity @lombok.Data class Bad {}")).isTrue();
        assertThat(hasEntityWithLombokData("@EntityScan @DataSource class Ok {}")).isFalse();
        assertThat(hasEntityWithLombokData("// never use @Data on @Entity\n@Entity class Ok {}")).isFalse();

        // Annotation hidden :default bypasses: value=, array {}, concurrency, prefix
        assertThat(hasHiddenAnnotationDefault("@Value(value = \"${a:b}\") int x;")).isTrue();
        assertThat(hasHiddenAnnotationDefault("@KafkaListener(topics = {\"${a:b}\"}) void m() {}")).isTrue();
        assertThat(hasHiddenAnnotationDefault("@KafkaListener(topics = \"${t}\", concurrency = \"${c:4}\") void m() {}")).isTrue();
        assertThat(hasHiddenAnnotationDefault("@Value(\"prefix-${a:b}\") String s;")).isTrue();
        assertThat(hasHiddenAnnotationDefault("// @Value(\"${a:b}\")\n@Value(\"${a}\") String s;")).isFalse();

        // Local path checks: Windows drives, file:/ URIs, macOS/Linux home dirs caught; http:// & SQL instance allowed
        assertThat(hasLocalAbsolutePath("see file:///tmp/a")).isTrue();
        assertThat(hasLocalAbsolutePath("path D:\\projects\\app")).isTrue();
        assertThat(hasLocalAbsolutePath("path C:/Users/dev/app")).isTrue();
        assertThat(hasLocalAbsolutePath("path /Users/alice/repo")).isTrue();
        assertThat(hasLocalAbsolutePath("path /home/dev/repo")).isTrue();
        assertThat(hasLocalAbsolutePath("http://localhost:8082/swagger-ui.html and localhost\\SQL2025")).isFalse();

        // Frontmatter globs scoping: globs in body outside --- ... --- must NOT pass
        List<String> bodyOnlyGlobs = extractFrontmatter(List.of("---", "description: test", "---", "globs:", "  - \"**\""));
        assertThat(hasGlobsInFrontmatter(bodyOnlyGlobs)).isFalse();
        List<String> inlineGlobs = extractFrontmatter(List.of("---", "globs: \"src/**\"", "---", "# Body"));
        assertThat(hasGlobsInFrontmatter(inlineGlobs)).isTrue();
    }

    private static List<String> extractFrontmatter(List<String> lines) {
        if (lines.isEmpty() || !"---".equals(lines.getFirst())) {
            return List.of();
        }
        for (int i = 1; i < lines.size(); i++) {
            if ("---".equals(lines.get(i))) {
                return i >= 2 ? lines.subList(1, i) : List.of();
            }
        }
        return List.of();
    }

    private static boolean hasGlobsInFrontmatter(List<String> frontmatterLines) {
        Pattern globsKey = Pattern.compile("^\\s*globs\\s*:\\s*(.*)$");
        for (int i = 0; i < frontmatterLines.size(); i++) {
            Matcher m = globsKey.matcher(stripYamlComment(frontmatterLines.get(i)));
            if (m.matches()) {
                if (!m.group(1).trim().isEmpty()) {
                    return true;
                }
                for (int j = i + 1; j < frontmatterLines.size(); j++) {
                    String next = stripYamlComment(frontmatterLines.get(j));
                    if (next.isBlank()) {
                        continue;
                    }
                    if (next.matches("^\\s*-\\s+\\S+.*$")) {
                        return true;
                    }
                    break;
                }
            }
        }
        return false;
    }

    private static String stripYamlComments(List<String> lines) {
        StringBuilder sb = new StringBuilder();
        for (String line : lines) {
            sb.append(stripYamlComment(line)).append('\n');
        }
        return sb.toString();
    }

    private static String stripYamlComment(String line) {
        boolean inSingle = false;
        boolean inDouble = false;
        boolean escaped = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inDouble) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    inDouble = false;
                }
            } else if (inSingle) {
                if (c == '\'') {
                    inSingle = false;
                }
            } else {
                if (c == '"') {
                    inDouble = true;
                } else if (c == '\'') {
                    inSingle = true;
                } else if (c == '#' && (i == 0 || Character.isWhitespace(line.charAt(i - 1)))) {
                    return line.substring(0, i);
                }
            }
        }
        return line;
    }

    private static List<String> findSecretViolations(List<String> yamlLines) {
        List<String> violations = new ArrayList<>();
        for (String line : yamlLines) {
            String clean = stripYamlComment(line);
            if (clean.isBlank()) {
                continue;
            }
            Matcher m = SECRET_LINE_PATTERN.matcher(clean);
            if (m.matches()) {
                String value = m.group(1).trim();
                if (!value.isEmpty() && !SAFE_SECRET_PLACEHOLDER_PATTERN.matcher(value).matches()) {
                    violations.add("Hardcoded/fallback secret: " + line);
                }
            }
            Matcher urlMatcher = URL_PASSWORD_PATTERN.matcher(clean);
            if (urlMatcher.find()) {
                String urlPw = urlMatcher.group(1).trim();
                if (!SAFE_SECRET_PLACEHOLDER_PATTERN.matcher(urlPw).matches()) {
                    violations.add("Embedded URL password: " + line);
                }
            }
        }
        return violations;
    }

    private static List<String> findKafkaAndJpaYamlViolations(List<String> yamlLines) {
        String active = stripYamlComments(yamlLines);
        List<String> violations = new ArrayList<>();
        if (Pattern.compile("(?m)^\\s*acks\\s*:\\s*['\"]?[01]['\"]?\\s*$").matcher(active).find()) {
            violations.add("Forbidden acks: 0 or 1");
        }
        if (!Pattern.compile("(?m)^\\s*acks\\s*:\\s*['\"]?all['\"]?\\s*$").matcher(active).find()) {
            violations.add("Missing active acks: all");
        }
        if (!Pattern.compile("(?m)^\\s*enable\\.idempotence\\s*:\\s*true\\s*$").matcher(active).find()) {
            violations.add("Missing active enable.idempotence: true");
        }
        if (!Pattern.compile("(?m)^\\s*value-deserializer\\s*:\\s*org\\.springframework\\.kafka\\.support\\.serializer\\.ErrorHandlingDeserializer\\s*$")
                .matcher(active).find()) {
            violations.add("Missing active ErrorHandlingDeserializer");
        }
        if (!Pattern.compile("(?m)^\\s*enable-auto-commit\\s*:\\s*false\\s*$").matcher(active).find()) {
            violations.add("Missing active enable-auto-commit: false");
        }
        if (!Pattern.compile("(?m)^\\s*open-in-view\\s*:\\s*false\\s*$").matcher(active).find()) {
            violations.add("Missing active open-in-view: false");
        }
        if (!Pattern.compile("(?m)^\\s*ddl-auto\\s*:\\s*none\\s*$").matcher(active).find()) {
            violations.add("Missing active ddl-auto: none");
        }
        if (!active.contains("useBulkCopyForBatchInsert=true")) {
            violations.add("Missing useBulkCopyForBatchInsert=true");
        }
        if (active.contains("hibernate.jdbc.batch_size")) {
            violations.add("Forbidden hibernate.jdbc.batch_size with IDENTITY entities");
        }
        return violations;
    }

    private static boolean hasEntityWithLombokData(String javaSource) {
        String codeOnly = stripJavaComments(javaSource);
        return ENTITY_ANNOTATION_PATTERN.matcher(codeOnly).find()
                && LOMBOK_DATA_PATTERN.matcher(codeOnly).find();
    }

    private static boolean hasHiddenAnnotationDefault(String javaSource) {
        String codeOnly = stripJavaComments(javaSource);
        return VALUE_COLON_DEFAULT_PATTERN.matcher(codeOnly).find()
                || KAFKA_LISTENER_COLON_DEFAULT_PATTERN.matcher(codeOnly).find();
    }

    private static boolean hasLocalAbsolutePath(String text) {
        return LOCAL_PATH_PATTERN.matcher(text).find();
    }

    private static String stripJavaComments(String source) {
        StringBuilder sb = new StringBuilder(source.length());
        int i = 0;
        int n = source.length();
        while (i < n) {
            char c = source.charAt(i);
            char next = (i + 1 < n) ? source.charAt(i + 1) : 0;
            if (c == '"' && i + 2 < n && source.charAt(i + 1) == '"' && source.charAt(i + 2) == '"') {
                sb.append("\"\"\"");
                i += 3;
                while (i < n) {
                    if (source.charAt(i) == '\\' && i + 1 < n) {
                        sb.append(source.charAt(i)).append(source.charAt(i + 1));
                        i += 2;
                    } else if (source.charAt(i) == '"' && i + 2 < n
                            && source.charAt(i + 1) == '"' && source.charAt(i + 2) == '"') {
                        sb.append("\"\"\"");
                        i += 3;
                        break;
                    } else {
                        sb.append(source.charAt(i));
                        i++;
                    }
                }
            } else if (c == '"' || c == '\'') {
                char quote = c;
                sb.append(c);
                i++;
                while (i < n) {
                    char ch = source.charAt(i);
                    sb.append(ch);
                    i++;
                    if (ch == '\\' && i < n) {
                        sb.append(source.charAt(i));
                        i++;
                    } else if (ch == quote) {
                        break;
                    }
                }
            } else if (c == '/' && next == '/') {
                i += 2;
                while (i < n && source.charAt(i) != '\n' && source.charAt(i) != '\r') {
                    i++;
                }
            } else if (c == '/' && next == '*') {
                i += 2;
                while (i + 1 < n && !(source.charAt(i) == '*' && source.charAt(i + 1) == '/')) {
                    if (source.charAt(i) == '\n') {
                        sb.append('\n');
                    }
                    i++;
                }
                i = Math.min(n, i + 2);
            } else {
                sb.append(c);
                i++;
            }
        }
        return sb.toString();
    }
}
