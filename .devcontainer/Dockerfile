FROM maven:3.9.9-amazoncorretto-8
# maven:...-amazoncorretto-8 is Amazon Linux 2 (yum), not Debian — no apt-get.
RUN yum install -y git curl ca-certificates glibc-langpack-en \
 && yum clean all \
 && rm -rf /var/cache/yum
ENV LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8 \
    JAVA_TOOL_OPTIONS="-Dfile.encoding=UTF-8" \
    MAVEN_OPTS="-Xmx2g"
WORKDIR /workspace
