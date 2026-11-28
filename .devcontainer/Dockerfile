FROM maven:3.9.9-eclipse-temurin-8
# Ubuntu 24.04 LTS (glibc 2.39) — the Amazon Linux 2 variant has glibc 2.26, which the
# VS Code server rejects (needs glibc >= 2.28 / GLIBCXX >= 3.4.25).
# Same toolchain: JDK 8 (Eclipse Temurin 1.8.0_452) + Maven 3.9.9; git, curl,
# ca-certificates and the en_US.UTF-8 locale are already installed in the image.
ENV LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8 \
    JAVA_TOOL_OPTIONS="-Dfile.encoding=UTF-8" \
    MAVEN_OPTS="-Xmx2g"
WORKDIR /workspace
