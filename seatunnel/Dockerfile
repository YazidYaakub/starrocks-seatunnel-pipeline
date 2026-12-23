# Slim SeaTunnel image: the official one bundles every connector (~8 GB on disk).
# This one carries the 3.1.0 release plus only the connectors the demo uses.
FROM eclipse-temurin:17-jre-jammy

ARG SEATUNNEL_VERSION=3.1.0
ARG SEATUNNEL_SHA512=ca855b7934c375146cdaec9ff0f86e030350210b1391c4fbebea10d472008046b4ca7d05bc4decd5fd2e5f8e57bcde22de79f26ad21bf2d00efbc018c5b613d8

ENV SEATUNNEL_HOME=/opt/seatunnel
WORKDIR /opt

# The Apache CDN is fast but keeps only recent releases; the archive keeps every
# release but can stall (seen in Codespaces), so try the CDN first.
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && TARBALL="seatunnel/${SEATUNNEL_VERSION}/apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz" \
 && { curl -fsSL --connect-timeout 20 --max-time 600 -o seatunnel.tar.gz "https://dlcdn.apache.org/${TARBALL}" \
   || curl -fsSL --connect-timeout 20 --retry 3 -o seatunnel.tar.gz "https://archive.apache.org/dist/${TARBALL}"; } \
 && echo "${SEATUNNEL_SHA512}  seatunnel.tar.gz" | sha512sum -c - \
 && tar -xzf seatunnel.tar.gz \
 && mv "apache-seatunnel-${SEATUNNEL_VERSION}" seatunnel \
 && rm seatunnel.tar.gz

WORKDIR ${SEATUNNEL_HOME}

# Install only the two connectors this pipeline needs.
RUN printf -- '--seatunnel-connectors--\nconnector-elasticsearch\nconnector-starrocks\n--end--\n' > config/plugin_config \
 && sh bin/install-plugin.sh ${SEATUNNEL_VERSION} \
 && ls connectors

# The StarRocks connector talks to StarRocks over the MySQL protocol, and Apache
# cannot bundle the MySQL JDBC driver (GPL), so it is added here.
ARG MYSQL_JDBC_VERSION=26.10.0
ARG MYSQL_JDBC_SHA256=cef70caf532833c9ab8f41f74773ce22c08bf503fad215c9c2ee1e9db87e759e
RUN curl -fsSL -o lib/mysql-connector-j.jar \
      "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/${MYSQL_JDBC_VERSION}/mysql-connector-j-${MYSQL_JDBC_VERSION}.jar" \
 && echo "${MYSQL_JDBC_SHA256}  lib/mysql-connector-j.jar" | sha256sum -c -

# The server shares StarRocks' network namespace, where 8080 is taken: move the
# REST API to 8090. Keep the server's heap within the container memory limit.
RUN sed -i 's/port: 8080/port: 8090/' config/seatunnel.yaml \
 && grep -q 'port: 8090' config/seatunnel.yaml \
 && sed -i -E 's/^-Xms.*/-Xms512m/; s/^-Xmx.*/-Xmx1536m/' config/jvm_options \
 && sed -i 's/^rootLogger.appenderRef.file.ref = fileAppender$/rootLogger.appenderRef.file.ref = routingAppender/' config/log4j2.properties \
 && grep -q 'appenderRef.file.ref = routingAppender' config/log4j2.properties

ENTRYPOINT ["./bin/seatunnel.sh"]
CMD ["--help"]
